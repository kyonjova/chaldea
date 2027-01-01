//! Multi-node auxiliary GPU service registry (`[[service]]` + dynamic `services.json`).
//!
//! Supports three lifecycle drivers (`docker`, `systemd`, `command`) plus read-only `monitor`,
//! running locally on the Orbit controller or over SSH on peer Spark nodes, with HTTP or TCP
//! probing (`kind = "comfy"` for queue/busy awareness, `kind = "http"` for `/health` & `/v1/models`,
//! or `kind = "tcp"` for direct TCP connect reachability).

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::process::Command;

use crate::config::{ComfyConfig, ServiceConfig, ServiceDriver, ServiceKind, SshConfig};
use crate::metrics::Store;
use crate::prom::{parse_authority_host_port, parse_http_url};

const PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
const POLL_INTERVAL: Duration = Duration::from_secs(2);
const DYNAMIC_FILE: &str = "services.json";
const MAX_DYNAMIC_SERVICES: usize = 64;
const MAX_PROBE_BYTES: usize = 1024 * 1024;

const fn default_stop_on_quiet_hours() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ServiceStatus {
    pub id: String,
    pub name: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    pub driver: String,
    pub node: String,
    pub url: String,
    /// `"config"` (`uplink.toml` / `[comfy]`) or `"dynamic"` (`services.json`).
    pub source: String,
    pub warn_on_flare_overlap: bool,
    #[serde(default = "default_stop_on_quiet_hours")]
    pub stop_on_quiet_hours: bool,
    /// `"stopped"`, `"starting"`, or `"ready"`.
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    pub running: u64,
    pub pending: u64,
    pub busy: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ram_total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ram_free: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vram_total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vram_free: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub torch_vram_total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub torch_vram_free: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub checked_at: u64,
}

#[derive(Clone, Debug)]
pub struct RegisteredService {
    pub config: ServiceConfig,
    pub source: &'static str,
}

#[derive(Debug)]
pub enum ServiceError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    Internal(String),
}

struct RegistryInner {
    static_entries: BTreeMap<String, ServiceConfig>,
    dynamic_entries: BTreeMap<String, ServiceConfig>,
    dynamic_stamp: Option<crate::keys::FileStamp>,
    statuses: BTreeMap<String, ServiceStatus>,
    state_dir: PathBuf,
}

pub struct ServiceRegistry {
    inner: Mutex<RegistryInner>,
}

use crate::util::now_millis;

pub fn is_valid_service_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && !id.starts_with('-')
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

pub fn is_valid_docker_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('-')
        && !name.contains("..")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

pub fn is_valid_systemd_unit(unit: &str) -> bool {
    !unit.is_empty()
        && unit.len() <= 128
        && !unit.starts_with('-')
        && !unit.contains("..")
        && unit
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.@:".contains(&b))
}

fn is_valid_node(node: &str) -> bool {
    !node.is_empty()
        && node.len() <= 128
        && !node.starts_with('-')
        && !node.contains("..")
        && node
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

fn is_valid_health_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= 256
        && !path.contains("..")
        && !path.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// Parse a strict `tcp://<host>:<port>` endpoint into `(host, port)`.
///
/// Requires the literal `tcp://` prefix, an explicit non-zero port (`1..=65535`), and no path,
/// query, fragment, userinfo, whitespace, or control characters. Strips surrounding brackets
/// from valid IPv6 literals (`tcp://[::1]:6768` -> `("::1", 6768)`) and normalizes wildcard
/// bind addresses (`0.0.0.0` / `*` -> `127.0.0.1`, `::` -> `::1`).
pub fn parse_tcp_url(raw: &str) -> Option<(String, u16)> {
    if raw.bytes().any(|b| b.is_ascii_control()) {
        return None;
    }
    let trimmed = raw.trim();
    if trimmed.bytes().any(|b| b.is_ascii_whitespace()) {
        return None;
    }
    let authority = trimmed.strip_prefix("tcp://")?;
    if authority.contains('/') || authority.contains('?') || authority.contains('#') {
        return None;
    }
    parse_authority_host_port(authority, None)
}

fn is_valid_http_service_url(raw: &str) -> bool {
    let trimmed = raw.trim();
    (trimmed.starts_with("http://") || trimmed.starts_with("https://"))
        && parse_http_url(trimmed).is_some()
}

/// Lexically normalize a path (collapse `.` and repeated slashes; `..` is rejected earlier).
fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            std::path::Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn sensitive_log_prefixes(expanded: &Path) -> bool {
    const SENSITIVE_SYSTEM: &[&str] = &[
        "/etc/shadow",
        "/etc/shadow-",
        "/etc/gshadow",
        "/etc/gshadow-",
        "/etc/sudoers",
        "/etc/sudoers.d",
        "/root/.ssh",
        "/proc/self/environ",
    ];
    let norm = normalize_lexical(expanded);
    if SENSITIVE_SYSTEM
        .iter()
        .any(|prefix| norm.starts_with(Path::new(prefix)))
    {
        return true;
    }
    let home = normalize_lexical(&crate::util::home_dir());
    let sensitive_home = [
        home.join(".config/chaldea"),
        home.join(".ssh"),
        home.join(".netrc"),
        home.join(".git-credentials"),
        home.join(".cache/huggingface/token"),
    ];
    sensitive_home.iter().any(|prefix| norm.starts_with(prefix))
}

/// Validate a service log path: must be absolute (or `~/...`), free of `..` traversal
/// components, and must not target sensitive credential/secret locations.
pub fn validate_service_log_path(path: &Path) -> Result<(), String> {
    let raw = path.to_string_lossy();
    if raw.trim().is_empty() {
        return Err("service log path must not be empty".into());
    }
    if !(raw.starts_with('/') || raw.starts_with("~/")) {
        return Err(format!(
            "invalid service log path '{raw}' (must be an absolute or ~/ path)"
        ));
    }
    if path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(format!(
            "invalid service log path '{raw}' (must not contain '..' traversal components)"
        ));
    }
    let expanded = crate::util::expand_tilde_path(path);
    if sensitive_log_prefixes(&expanded) {
        return Err(format!(
            "invalid service log path '{raw}' (refusing sensitive credential/secret path)"
        ));
    }
    Ok(())
}

/// Expand `~/` and, for controller-local logs, re-validate the canonical target when it exists
/// (defense against a symlink placed at the log path pointing at a sensitive file). The expanded
/// non-canonical path is returned so rotating symlink names work with `tail -F`. Remote-node logs
/// are validated lexically only on the controller because the filesystem lives on the peer.
fn resolve_validated_log_path(path: &Path, is_local: bool) -> Result<PathBuf, String> {
    validate_service_log_path(path)?;
    let expanded = crate::util::expand_tilde_path(path);
    if is_local
        && let Ok(canon) = std::fs::canonicalize(&expanded)
        && sensitive_log_prefixes(&canon)
    {
        return Err(format!(
            "refusing service log path '{}' (resolves to a sensitive credential/secret path)",
            path.display()
        ));
    }
    Ok(expanded)
}

/// Validate a [`ServiceConfig`]. When `allow_command_driver` is `false` (HTTP registration),
/// `driver = "command"` is rejected to prevent arbitrary command execution over the API.
pub fn validate_service_config(
    cfg: &ServiceConfig,
    allow_command_driver: bool,
) -> Result<(), String> {
    let id = cfg.id.trim();
    if !is_valid_service_id(id) {
        return Err(format!(
            "invalid service id '{id}' (use 1-64 lowercase letters, digits, '-' or '_')"
        ));
    }
    if let Some(log_path) = cfg.log.as_deref()
        && !log_path.as_os_str().is_empty()
    {
        validate_service_log_path(log_path)?;
    }
    if !allow_command_driver {
        let non_empty_path = |p: &Option<PathBuf>| {
            p.as_deref()
                .is_some_and(|path| !path.as_os_str().is_empty())
        };
        if non_empty_path(&cfg.log) {
            return Err(
                "log cannot be set when registering a service over HTTP; configure it in uplink.toml or via `chaldea service add`"
                    .into(),
            );
        }
        if non_empty_path(&cfg.pid_file) {
            return Err(
                "pid_file cannot be set when registering a service over HTTP; configure it in uplink.toml or via `chaldea service add`"
                    .into(),
            );
        }
        if !cfg.start.is_empty() {
            return Err(
                "start command cannot be set when registering a service over HTTP; configure it in uplink.toml or via `chaldea service add`"
                    .into(),
            );
        }
        if !cfg.stop.is_empty() {
            return Err(
                "stop command cannot be set when registering a service over HTTP; configure it in uplink.toml or via `chaldea service add`"
                    .into(),
            );
        }
    }
    match cfg.kind {
        ServiceKind::Tcp => {
            if parse_tcp_url(&cfg.url).is_none() {
                return Err(format!(
                    "invalid service url '{}' (kind 'tcp' requires a valid tcp://<host>:<port> URL with explicit port)",
                    cfg.url
                ));
            }
            if let Some(pub_url) = &cfg.public_url
                && !(is_valid_http_service_url(pub_url) || parse_tcp_url(pub_url).is_some())
            {
                return Err(format!("invalid public_url '{pub_url}'"));
            }
            if let Some(path) = cfg.health_path.as_deref()
                && !path.trim().is_empty()
            {
                return Err(
                    "health_path is not supported for kind 'tcp' services (omit health_path)"
                        .into(),
                );
            }
        }
        ServiceKind::Http | ServiceKind::Comfy => {
            if !is_valid_http_service_url(&cfg.url) {
                return Err(format!(
                    "invalid service url '{}' (must be a valid http:// or https:// URL)",
                    cfg.url
                ));
            }
            if let Some(pub_url) = &cfg.public_url
                && !is_valid_http_service_url(pub_url)
            {
                return Err(format!("invalid public_url '{pub_url}'"));
            }
            if let Some(path) = cfg.health_path.as_deref()
                && !is_valid_health_path(path)
            {
                return Err(format!(
                    "invalid health_path '{path}' (must start with '/')"
                ));
            }
        }
    }
    if let Some(node) = cfg.node.as_deref().map(str::trim).filter(|s| !s.is_empty())
        && !is_valid_node(node)
    {
        return Err(format!("invalid node name '{node}'"));
    }
    match cfg.driver {
        ServiceDriver::Docker => {
            let name = cfg.container.as_deref().map(str::trim).unwrap_or("");
            if !is_valid_docker_name(name) {
                return Err(format!(
                    "driver 'docker' requires a valid container name (got '{name}')"
                ));
            }
        }
        ServiceDriver::Systemd => {
            if !allow_command_driver && !cfg.systemd_user {
                return Err(
                    "system-level systemd units (systemd_user=false) cannot be registered over HTTP; configure them in uplink.toml or via `chaldea service add --system-unit`"
                        .into(),
                );
            }
            let unit = cfg.unit.as_deref().map(str::trim).unwrap_or("");
            if !is_valid_systemd_unit(unit) {
                return Err(format!(
                    "driver 'systemd' requires a valid unit name (got '{unit}')"
                ));
            }
        }
        ServiceDriver::Command => {
            if !allow_command_driver {
                return Err(
                    "driver 'command' cannot be registered over HTTP; configure it in uplink.toml or via `chaldea service add`"
                        .into(),
                );
            }
            if cfg.start.first().is_none_or(|p| p.trim().is_empty()) {
                return Err("driver 'command' requires a non-empty start command".into());
            }
            if !cfg.stop.is_empty() && cfg.stop.first().is_some_and(|p| p.trim().is_empty()) {
                return Err("driver 'command' stop command cannot have an empty program".into());
            }
        }
        ServiceDriver::Monitor => {}
    }
    Ok(())
}

/// Convert legacy `[comfy]` config into a static `ServiceConfig` (`id = "comfy"`).
pub fn from_legacy_comfy(cfg: &ComfyConfig) -> ServiceConfig {
    ServiceConfig {
        id: "comfy".into(),
        name: Some("ComfyUI".into()),
        kind: ServiceKind::Comfy,
        category: Some("media".into()),
        driver: if cfg.start.is_empty() && cfg.stop.is_empty() {
            ServiceDriver::Monitor
        } else {
            ServiceDriver::Command
        },
        node: Some(crate::sys::hostname_short()),
        url: cfg.url.clone(),
        public_url: cfg.public_url.clone(),
        health_path: None,
        container: None,
        unit: None,
        systemd_user: true,
        start: cfg.start.clone(),
        stop: cfg.stop.clone(),
        log: cfg.log.clone(),
        pid_file: cfg.pid_file.clone(),
        warn_on_flare_overlap: true,
        stop_on_quiet_hours: true,
        start_timeout_seconds: cfg.start_timeout_seconds,
        stop_timeout_seconds: cfg.stop_timeout_seconds,
    }
}

pub fn load_dynamic_file(state_dir: &Path) -> Vec<ServiceConfig> {
    let path = state_dir.join(DYNAMIC_FILE);
    let Ok(text) = std::fs::read_to_string(&path) else {
        return Vec::new();
    };
    serde_json::from_str::<Vec<ServiceConfig>>(&text).unwrap_or_default()
}

fn dynamic_file_stamp(state_dir: &Path) -> Option<crate::keys::FileStamp> {
    std::fs::metadata(state_dir.join(DYNAMIC_FILE))
        .ok()
        .map(|m| crate::keys::stamp_of(&m))
}

pub fn save_dynamic_file(state_dir: &Path, list: &[ServiceConfig]) -> Result<(), String> {
    let path = state_dir.join(DYNAMIC_FILE);
    crate::config::write_atomic_json_0600(&path, list)
        .map_err(|e| format!("cannot replace {}: {e}", path.display()))
}

/// Validate a persisted service entry. Config-file and `services.json` entries whose only
/// invalid field is `log` are preserved with logging disabled (after a warning) so they remain
/// listed, stoppable, and visible to Quiet Hours/UPS/maintenance guards.
fn sanitize_loaded_service(svc: &ServiceConfig) -> Result<ServiceConfig, String> {
    match validate_service_config(svc, true) {
        Ok(()) => Ok(svc.clone()),
        Err(err) => {
            if svc.log.is_some() {
                let mut cleaned = svc.clone();
                cleaned.log = None;
                if validate_service_config(&cleaned, true).is_ok() {
                    warn_invalid_service(&cleaned.id, &format!("{err}; ignoring its log setting"));
                    return Ok(cleaned);
                }
            }
            Err(err)
        }
    }
}

/// Validate a batch of persisted service entries, skipping ids already present in `excluded`.
fn validated_service_entries<'a>(
    entries: impl IntoIterator<Item = &'a ServiceConfig>,
    excluded: &BTreeMap<String, ServiceConfig>,
) -> BTreeMap<String, ServiceConfig> {
    let mut out = BTreeMap::new();
    for svc in entries {
        if excluded.contains_key(&svc.id) {
            continue;
        }
        match sanitize_loaded_service(svc) {
            Ok(clean) => {
                out.insert(clean.id.clone(), clean);
            }
            Err(err) => warn_invalid_service(&svc.id, &err),
        }
    }
    out
}

fn warn_invalid_service(service_id: &str, reason: &str) {
    if tracing::dispatcher::has_been_set() {
        tracing::warn!(service_id = %service_id, error = %reason, "ignoring invalid service entry");
    } else {
        eprintln!("uplink: ignoring invalid service entry '{service_id}': {reason}");
    }
}

impl RegistryInner {
    fn sync_dynamic_from_disk(&mut self) {
        let current_stamp = dynamic_file_stamp(&self.state_dir);
        if current_stamp == self.dynamic_stamp {
            return;
        }
        let loaded = load_dynamic_file(&self.state_dir);
        let reloaded = validated_service_entries(loaded.iter(), &self.static_entries);
        self.statuses
            .retain(|id, _| self.static_entries.contains_key(id) || reloaded.contains_key(id));
        self.dynamic_entries = reloaded;
        self.dynamic_stamp = current_stamp;
    }
}

impl ServiceRegistry {
    pub fn open(
        legacy_comfy: Option<&ComfyConfig>,
        configured: &[ServiceConfig],
        state_dir: PathBuf,
    ) -> Self {
        let mut static_entries = BTreeMap::new();
        if let Some(c) = legacy_comfy {
            let entry = from_legacy_comfy(c);
            static_entries.insert(entry.id.clone(), entry);
        }
        let no_exclusions = BTreeMap::new();
        static_entries.extend(validated_service_entries(configured.iter(), &no_exclusions));
        let loaded_dynamic = load_dynamic_file(&state_dir);
        let dynamic_entries = validated_service_entries(loaded_dynamic.iter(), &static_entries);
        let dynamic_stamp = dynamic_file_stamp(&state_dir);
        Self {
            inner: Mutex::new(RegistryInner {
                static_entries,
                dynamic_entries,
                dynamic_stamp,
                statuses: BTreeMap::new(),
                state_dir,
            }),
        }
    }

    pub fn list_configs(&self) -> Vec<RegisteredService> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.sync_dynamic_from_disk();
        let mut out = Vec::with_capacity(inner.static_entries.len() + inner.dynamic_entries.len());
        for cfg in inner.static_entries.values() {
            out.push(RegisteredService {
                config: cfg.clone(),
                source: "config",
            });
        }
        for cfg in inner.dynamic_entries.values() {
            if !inner.static_entries.contains_key(&cfg.id) {
                out.push(RegisteredService {
                    config: cfg.clone(),
                    source: "dynamic",
                });
            }
        }
        out
    }

    pub fn get(&self, id: &str) -> Option<RegisteredService> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.sync_dynamic_from_disk();
        if let Some(cfg) = inner.static_entries.get(id) {
            return Some(RegisteredService {
                config: cfg.clone(),
                source: "config",
            });
        }
        inner.dynamic_entries.get(id).map(|cfg| RegisteredService {
            config: cfg.clone(),
            source: "dynamic",
        })
    }

    pub fn register_dynamic(
        &self,
        mut cfg: ServiceConfig,
        allow_command_driver: bool,
    ) -> Result<RegisteredService, ServiceError> {
        cfg.id = cfg.id.trim().to_owned();
        if let Some(node) = &mut cfg.node {
            let trimmed = node.trim().to_owned();
            if trimmed.is_empty() {
                cfg.node = None;
            } else {
                *node = trimmed;
            }
        }
        validate_service_config(&cfg, allow_command_driver).map_err(ServiceError::BadRequest)?;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.sync_dynamic_from_disk();
        if inner.static_entries.contains_key(&cfg.id) {
            return Err(ServiceError::Conflict(format!(
                "service '{}' is statically configured in uplink.toml",
                cfg.id
            )));
        }
        if inner.dynamic_entries.contains_key(&cfg.id) {
            return Err(ServiceError::Conflict(format!(
                "service '{}' is already registered",
                cfg.id
            )));
        }
        if inner.dynamic_entries.len() >= MAX_DYNAMIC_SERVICES {
            return Err(ServiceError::BadRequest(format!(
                "maximum of {MAX_DYNAMIC_SERVICES} dynamic services reached"
            )));
        }
        inner.dynamic_entries.insert(cfg.id.clone(), cfg.clone());
        let list: Vec<ServiceConfig> = inner.dynamic_entries.values().cloned().collect();
        if let Err(err) = save_dynamic_file(&inner.state_dir, &list) {
            inner.dynamic_entries.remove(&cfg.id);
            return Err(ServiceError::Internal(err));
        }
        inner.dynamic_stamp = dynamic_file_stamp(&inner.state_dir);
        Ok(RegisteredService {
            config: cfg,
            source: "dynamic",
        })
    }

    pub fn deregister_dynamic(&self, id: &str) -> Result<ServiceConfig, ServiceError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.sync_dynamic_from_disk();
        if inner.static_entries.contains_key(id) {
            return Err(ServiceError::Conflict(format!(
                "service '{id}' is defined in uplink.toml; remove it from uplink.toml instead"
            )));
        }
        let Some(removed) = inner.dynamic_entries.remove(id) else {
            return Err(ServiceError::NotFound(format!("no service named '{id}'")));
        };
        inner.statuses.remove(id);
        let list: Vec<ServiceConfig> = inner.dynamic_entries.values().cloned().collect();
        if let Err(err) = save_dynamic_file(&inner.state_dir, &list) {
            inner.dynamic_entries.insert(id.to_owned(), removed);
            return Err(ServiceError::Internal(err));
        }
        inner.dynamic_stamp = dynamic_file_stamp(&inner.state_dir);
        Ok(removed)
    }

    pub fn set_status(&self, status: ServiceStatus) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .statuses
            .insert(status.id.clone(), status);
    }

    pub fn status(&self, id: &str) -> Option<ServiceStatus> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .statuses
            .get(id)
            .cloned()
    }

    pub fn all_statuses(&self) -> Vec<ServiceStatus> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.sync_dynamic_from_disk();
        let mut out = Vec::new();
        let configs = inner
            .static_entries
            .iter()
            .map(|(k, v)| (k, v, "config"))
            .chain(
                inner
                    .dynamic_entries
                    .iter()
                    .filter(|(k, _)| !inner.static_entries.contains_key(*k))
                    .map(|(k, v)| (k, v, "dynamic")),
            );
        for (id, cfg, source) in configs {
            if let Some(st) = inner.statuses.get(id) {
                out.push(st.clone());
            } else {
                out.push(default_status(cfg, source));
            }
        }
        out
    }

    /// Running services with `warn_on_flare_overlap = true` that sit on any of `target_nodes`
    /// (or any node when `target_nodes` is empty).
    pub fn overlapping_warnings(&self, target_nodes: &[String]) -> Vec<(String, String)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut hits = Vec::new();
        for st in inner.statuses.values() {
            if !st.warn_on_flare_overlap || st.state == "stopped" {
                continue;
            }
            let overlaps = target_nodes.is_empty()
                || target_nodes
                    .iter()
                    .any(|n| n.eq_ignore_ascii_case(&st.node));
            if overlaps {
                hits.push((st.name.clone(), st.node.clone()));
            }
        }
        hits
    }
}

pub fn effective_node(cfg: &ServiceConfig) -> String {
    cfg.node
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(crate::sys::hostname_short)
}

fn default_status(cfg: &ServiceConfig, source: &str) -> ServiceStatus {
    ServiceStatus {
        id: cfg.id.clone(),
        name: cfg.name.clone().unwrap_or_else(|| cfg.id.clone()),
        kind: cfg.kind.as_str().to_owned(),
        category: cfg.category.clone(),
        driver: cfg.driver.as_str().to_owned(),
        node: effective_node(cfg),
        url: crate::gateway::redact_url_credentials(cfg.public_url.as_deref().unwrap_or(&cfg.url)),
        source: source.to_owned(),
        warn_on_flare_overlap: cfg.warn_on_flare_overlap,
        stop_on_quiet_hours: cfg.stop_on_quiet_hours,
        state: "stopped".into(),
        latency_ms: None,
        http_status: None,
        version: None,
        running: 0,
        pending: 0,
        busy: false,
        models: Vec::new(),
        ram_total: None,
        ram_free: None,
        vram_total: None,
        vram_free: None,
        torch_vram_total: None,
        torch_vram_free: None,
        last_error: None,
        checked_at: 0,
    }
}

async fn http_or_https_get(
    use_https: bool,
    host: &str,
    port: u16,
    path: &str,
) -> Result<(u16, String, u64), String> {
    let started = Instant::now();
    let scheme = if use_https { "https" } else { "http" };
    let host_hdr = crate::prom::format_host_header(host, port);
    let url = format!("{scheme}://{host_hdr}{path}");
    tokio::time::timeout(PROBE_TIMEOUT, async {
        let resp = crate::http::local_probe_client()
            .get(&url)
            .timeout(PROBE_TIMEOUT)
            .header(reqwest::header::ACCEPT, "application/json, */*")
            .send()
            .await
            .map_err(|e| crate::http::format_reqwest_error(&url, e))?;
        let code = resp.status().as_u16();
        let body = crate::http::read_bounded_text(resp, &url, MAX_PROBE_BYTES, false).await?;
        Ok((code, body, started.elapsed().as_millis() as u64))
    })
    .await
    .map_err(|_| "probe timed out".to_owned())?
}

use crate::util::pid_file_alive as pid_alive;

fn extract_models_from_json(text: &str) -> Vec<String> {
    let Ok(val) = serde_json::from_str::<Value>(text) else {
        return Vec::new();
    };
    val.get("data")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| item.get("id").and_then(Value::as_str).map(str::to_owned))
                .take(16)
                .collect()
        })
        .unwrap_or_default()
}

/// Probe one service once over HTTP or TCP (mapping node hostnames via `orbit_addrs` when present).
pub async fn probe_once(
    svc: &RegisteredService,
    orbit_addrs: &HashMap<String, String>,
) -> ServiceStatus {
    let cfg = &svc.config;
    let mut status = default_status(cfg, svc.source);
    status.checked_at = now_millis();

    let use_https = cfg.url.trim().starts_with("https://");
    let parsed_endpoint = match cfg.kind {
        ServiceKind::Tcp => parse_tcp_url(&cfg.url),
        ServiceKind::Http | ServiceKind::Comfy => parse_http_url(&cfg.url),
    };
    let Some((raw_host, port)) = parsed_endpoint else {
        status.last_error = Some(format!(
            "invalid url '{}'",
            crate::gateway::redact_url_credentials(&cfg.url)
        ));
        return status;
    };
    let host = if raw_host != "127.0.0.1" && raw_host != "localhost" && raw_host != "::1" {
        orbit_addrs
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&raw_host))
            .map(|(_, v)| v.clone())
            .unwrap_or(raw_host)
    } else {
        raw_host
    };

    match cfg.kind {
        ServiceKind::Tcp => {
            let started = Instant::now();
            let connect_res = tokio::time::timeout(
                PROBE_TIMEOUT,
                tokio::net::TcpStream::connect((host.as_str(), port)),
            )
            .await;
            match connect_res {
                Ok(Ok(_stream)) => {
                    status.state = "ready".into();
                    status.latency_ms = Some(started.elapsed().as_millis() as u64);
                }
                Ok(Err(_)) | Err(_) => {
                    let starting = crate::sys::is_local_node(&status.node)
                        && cfg.pid_file.as_deref().is_some_and(pid_alive);
                    status.state = if starting { "starting" } else { "stopped" }.into();
                }
            }
        }
        ServiceKind::Comfy => {
            match http_or_https_get(use_https, &host, port, "/system_stats").await {
                Ok((200, body, ms)) => {
                    status.state = "ready".into();
                    status.http_status = Some(200);
                    status.latency_ms = Some(ms);
                    if let Ok(stats) = serde_json::from_str::<Value>(&body) {
                        status.version = stats["system"]["comfyui_version"]
                            .as_str()
                            .map(str::to_owned);
                        status.ram_total = stats["system"]["ram_total"].as_u64();
                        status.ram_free = stats["system"]["ram_free"].as_u64();
                        let dev0 = &stats["devices"][0];
                        status.vram_total = dev0["vram_total"].as_u64();
                        status.vram_free = dev0["vram_free"].as_u64();
                        status.torch_vram_total = dev0["torch_vram_total"].as_u64();
                        status.torch_vram_free = dev0["torch_vram_free"].as_u64();
                    }
                    if let Ok((200, q_body, _)) =
                        http_or_https_get(use_https, &host, port, "/queue").await
                        && let Ok(q) = serde_json::from_str::<Value>(&q_body)
                    {
                        status.running = q["queue_running"]
                            .as_array()
                            .map(|a| a.len() as u64)
                            .unwrap_or(0);
                        status.pending = q["queue_pending"]
                            .as_array()
                            .map(|a| a.len() as u64)
                            .unwrap_or(0);
                        status.busy = status.running + status.pending > 0;
                    }
                }
                Ok((code, _, ms)) => {
                    status.http_status = Some(code);
                    status.latency_ms = Some(ms);
                    status.state = "starting".into();
                }
                Err(_) => {
                    let starting = crate::sys::is_local_node(&status.node)
                        && cfg.pid_file.as_deref().is_some_and(pid_alive);
                    status.state = if starting { "starting" } else { "stopped" }.into();
                }
            }
        }
        ServiceKind::Http => {
            let primary = cfg.health_path.as_deref().unwrap_or("/health");
            match http_or_https_get(use_https, &host, port, primary).await {
                Ok((code, body, ms)) if (200..300).contains(&code) => {
                    status.state = "ready".into();
                    status.http_status = Some(code);
                    status.latency_ms = Some(ms);
                    status.models = extract_models_from_json(&body);
                    // If primary wasn't `/v1/models`, opportunistically check `/v1/models` when empty.
                    if status.models.is_empty()
                        && primary != "/v1/models"
                        && let Ok((200, m_body, _)) =
                            http_or_https_get(use_https, &host, port, "/v1/models").await
                    {
                        status.models = extract_models_from_json(&m_body);
                    }
                }
                Ok((code, _, ms)) => {
                    // Fallback to `/v1/models` if default `/health` returned 404.
                    if cfg.health_path.is_none()
                        && let Ok((200, m_body, ms2)) =
                            http_or_https_get(use_https, &host, port, "/v1/models").await
                    {
                        status.state = "ready".into();
                        status.http_status = Some(200);
                        status.latency_ms = Some(ms2);
                        status.models = extract_models_from_json(&m_body);
                    } else {
                        status.http_status = Some(code);
                        status.latency_ms = Some(ms);
                        status.state = if code == 503 { "starting" } else { "stopped" }.into();
                        status.last_error = Some(format!("{primary} returned HTTP {code}"));
                    }
                }
                Err(_) => {
                    let starting = crate::sys::is_local_node(&status.node)
                        && cfg.pid_file.as_deref().is_some_and(pid_alive);
                    status.state = if starting { "starting" } else { "stopped" }.into();
                }
            }
        }
    }
    status
}

/// Build the argv words for starting or stopping a service on its host.
pub fn lifecycle_words(cfg: &ServiceConfig, start: bool) -> Result<Vec<String>, String> {
    let verb = if start { "start" } else { "stop" };
    match cfg.driver {
        ServiceDriver::Docker => {
            let name = cfg
                .container
                .as_deref()
                .map(str::trim)
                .filter(|s| is_valid_docker_name(s))
                .ok_or_else(|| format!("service '{}' has invalid docker container name", cfg.id))?;
            Ok(vec!["docker".into(), verb.into(), name.to_owned()])
        }
        ServiceDriver::Systemd => {
            let unit = cfg
                .unit
                .as_deref()
                .map(str::trim)
                .filter(|s| is_valid_systemd_unit(s))
                .ok_or_else(|| format!("service '{}' has invalid systemd unit name", cfg.id))?;
            let mut words = vec!["systemctl".into()];
            if cfg.systemd_user {
                words.push("--user".into());
            }
            words.push(verb.into());
            words.push(unit.to_owned());
            Ok(words)
        }
        ServiceDriver::Command => {
            let words = if start { &cfg.start } else { &cfg.stop };
            if words.first().is_none_or(|p| p.trim().is_empty()) {
                return Err(format!(
                    "service '{}' has no {verb} command configured",
                    cfg.id
                ));
            }
            Ok(words.clone())
        }
        ServiceDriver::Monitor => Err(format!(
            "service '{}' uses driver 'monitor' and cannot be {verb}ed by Chaldea",
            cfg.id
        )),
    }
}

fn build_ssh_command(target: &str, remote: &str, allocate_pty: bool) -> Command {
    let mut cmd = crate::ssh::build_peer_ssh_command(target, remote, 5, allocate_pty);
    cmd.stdin(Stdio::null()).kill_on_drop(true);
    cmd
}

/// Build all candidate commands for executing `words` locally or over SSH (with `orbit.toml` IP
/// fallbacks when hostname SSH fails with exit code 255).
pub fn wrap_for_node_candidates(
    node: &str,
    words: &[String],
    ssh: &SshConfig,
    orbit_addrs: &HashMap<String, String>,
) -> Result<Vec<(Command, String)>, String> {
    let Some((prog, args)) = words.split_first() else {
        return Err("empty command".into());
    };
    if prog.trim().is_empty() {
        return Err("empty command".into());
    }
    if crate::sys::is_local_node(node) {
        let mut cmd = Command::new(prog);
        cmd.args(args).stdin(Stdio::null()).kill_on_drop(true);
        return Ok(vec![(cmd, words.join(" "))]);
    }
    let candidates = crate::ssh::candidate_targets(node, ssh, orbit_addrs);
    if candidates.is_empty() {
        return Err(format!("no SSH target available for node '{node}'"));
    }
    let remote = crate::util::shell_join(words);
    Ok(candidates
        .into_iter()
        .map(|target| {
            let cmd = build_ssh_command(&target, &remote, false);
            let display = format!("ssh -- {target} {remote}");
            (cmd, display)
        })
        .collect())
}

fn wrap_for_node_log_stream(
    node: &str,
    words: &[String],
    ssh: &SshConfig,
    orbit_addrs: &HashMap<String, String>,
) -> Result<Command, String> {
    let Some((prog, args)) = words.split_first() else {
        return Err("empty command".into());
    };
    if prog.trim().is_empty() {
        return Err("empty command".into());
    }
    if crate::sys::is_local_node(node) {
        let mut cmd = Command::new(prog);
        cmd.args(args).stdin(Stdio::null()).kill_on_drop(true);
        return Ok(cmd);
    }
    let candidates = crate::ssh::candidate_targets(node, ssh, orbit_addrs);
    // Prefer an explicit orbit.toml IP target when present for streaming logs (no fallback loop).
    let target = candidates
        .iter()
        .find(|t| {
            let host_part = t.rsplit_once('@').map_or(t.as_str(), |(_, h)| h);
            host_part.parse::<std::net::IpAddr>().is_ok()
        })
        .or_else(|| candidates.first())
        .cloned()
        .ok_or_else(|| format!("no SSH target available for node '{node}'"))?;
    let remote = crate::util::shell_join(words);
    Ok(build_ssh_command(&target, &remote, true))
}

pub enum LogSource {
    LocalFile(PathBuf),
    Command(Command),
}

/// Build the live log follower for `GET /api/services/{id}/logs`.
pub fn build_log_source(
    cfg: &ServiceConfig,
    ssh: &SshConfig,
    orbit_addrs: &HashMap<String, String>,
) -> Result<LogSource, String> {
    let node = effective_node(cfg);
    match cfg.driver {
        ServiceDriver::Docker => {
            let name = cfg
                .container
                .as_deref()
                .map(str::trim)
                .filter(|s| is_valid_docker_name(s))
                .ok_or_else(|| format!("service '{}' has invalid container name", cfg.id))?;
            let words = vec![
                "docker".into(),
                "logs".into(),
                "-f".into(),
                "--tail".into(),
                "200".into(),
                name.to_owned(),
            ];
            let mut cmd = wrap_for_node_log_stream(&node, &words, ssh, orbit_addrs)?;
            cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
            Ok(LogSource::Command(cmd))
        }
        ServiceDriver::Systemd => {
            let unit = cfg
                .unit
                .as_deref()
                .map(str::trim)
                .filter(|s| is_valid_systemd_unit(s))
                .ok_or_else(|| format!("service '{}' has invalid unit name", cfg.id))?;
            let mut words = vec!["journalctl".into()];
            if cfg.systemd_user {
                words.push("--user".into());
            }
            words.extend([
                "-u".into(),
                unit.to_owned(),
                "-n".into(),
                "200".into(),
                "-f".into(),
                "--no-pager".into(),
            ]);
            let mut cmd = wrap_for_node_log_stream(&node, &words, ssh, orbit_addrs)?;
            cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
            Ok(LogSource::Command(cmd))
        }
        ServiceDriver::Command => {
            let Some(log_path) = cfg.log.as_ref() else {
                return Err(format!("service '{}' has no log path configured", cfg.id));
            };
            let is_local = crate::sys::is_local_node(&node);
            let resolved_log = resolve_validated_log_path(log_path, is_local)
                .map_err(|e| format!("service '{}': {e}", cfg.id))?;
            if is_local {
                if !resolved_log.exists() {
                    return Err(format!(
                        "log file {} does not exist",
                        resolved_log.display()
                    ));
                }
                Ok(LogSource::LocalFile(resolved_log))
            } else {
                let words = vec![
                    "tail".into(),
                    "-n".into(),
                    "200".into(),
                    "-F".into(),
                    resolved_log.display().to_string(),
                ];
                let mut cmd = wrap_for_node_log_stream(&node, &words, ssh, orbit_addrs)?;
                cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
                Ok(LogSource::Command(cmd))
            }
        }
        ServiceDriver::Monitor => Err(format!(
            "service '{}' uses driver 'monitor' and has no log stream",
            cfg.id
        )),
    }
}

/// Single stop-eligibility predicate shared across `control`, `maint`, `quiet_hours`, `ups`, and
/// `workload`: returns `true` iff Chaldea has a valid executable stop command for `cfg`.
pub(crate) fn is_stoppable(cfg: &ServiceConfig) -> bool {
    lifecycle_words(cfg, false).is_ok()
}

/// Project a `ServiceKind::Comfy` status into the legacy `ComfyState` wire shape for `Store::comfy()`.
impl ServiceStatus {
    pub(crate) fn to_comfy_state(&self) -> crate::comfy::ComfyState {
        let state: &'static str = match self.state.as_str() {
            "ready" => "ready",
            "starting" => "starting",
            _ => "stopped",
        };
        crate::comfy::ComfyState {
            state,
            url: self.url.clone(),
            version: self.version.clone(),
            running: self.running,
            pending: self.pending,
            busy: self.busy,
            ram_total: self.ram_total,
            ram_free: self.ram_free,
            vram_total: self.vram_total,
            vram_free: self.vram_free,
            torch_vram_total: self.torch_vram_total,
            torch_vram_free: self.torch_vram_free,
            checked_at: self.checked_at,
        }
    }
}

/// Background 2 s poller probing every registered service and publishing into [`Store`].
pub async fn supervise(
    registry: Arc<ServiceRegistry>,
    orbit_config: Option<PathBuf>,
    store: Arc<Store>,
    has_legacy_comfy: bool,
) {
    loop {
        let list = registry.list_configs();
        if !list.is_empty() {
            let orbit_addrs = crate::ssh::load_orbit_addresses(orbit_config.as_deref());
            let mut latest = Vec::with_capacity(list.len());
            for svc in &list {
                let st = probe_once(svc, &orbit_addrs).await;
                if has_legacy_comfy
                    && svc.source == "config"
                    && svc.config.id == "comfy"
                    && svc.config.kind == ServiceKind::Comfy
                {
                    store.set_comfy(st.to_comfy_state());
                }
                registry.set_status(st.clone());
                latest.push(st);
            }
            store.set_services(latest);
        } else {
            store.set_services(Vec::new());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::get;

    #[test]
    fn validates_drivers_and_blocks_command_driver_over_http() {
        let docker_ok = ServiceConfig {
            id: "nemotron-embed".into(),
            driver: ServiceDriver::Docker,
            container: Some("nemotron-embed".into()),
            url: "http://192.0.2.12:8010".into(),
            ..ServiceConfig::default()
        };
        assert!(validate_service_config(&docker_ok, false).is_ok());

        let systemd_ok = ServiceConfig {
            id: "kokoro-tts".into(),
            driver: ServiceDriver::Systemd,
            unit: Some("kokoro-tts.service".into()),
            url: "http://192.0.2.13:8880".into(),
            ..ServiceConfig::default()
        };
        assert!(validate_service_config(&systemd_ok, false).is_ok());

        let cmd_cfg = ServiceConfig {
            id: "custom-script".into(),
            driver: ServiceDriver::Command,
            start: vec!["/usr/local/bin/start-it".into()],
            url: "http://127.0.0.1:9000".into(),
            ..ServiceConfig::default()
        };
        assert!(validate_service_config(&cmd_cfg, false).is_err());
        assert!(validate_service_config(&cmd_cfg, true).is_ok());

        // Rejects injection in container/unit/id.
        let bad_docker = ServiceConfig {
            id: "bad-c".into(),
            driver: ServiceDriver::Docker,
            container: Some("foo;rm -rf /".into()),
            url: "http://127.0.0.1:8010".into(),
            ..ServiceConfig::default()
        };
        assert!(validate_service_config(&bad_docker, true).is_err());

        // HTTPS monitor services are accepted cleanly.
        let https_mon = ServiceConfig {
            id: "uplink-tls".into(),
            driver: ServiceDriver::Monitor,
            url: "https://127.0.0.1:7575".into(),
            health_path: Some("/api/health".into()),
            ..ServiceConfig::default()
        };
        assert!(validate_service_config(&https_mon, false).is_ok());
    }

    #[tokio::test]
    async fn probes_http_service_and_extracts_loaded_models() {
        let app = Router::new()
            .route("/health", get(|| async { "ok" }))
            .route(
                "/v1/models",
                get(|| async {
                    r#"{"object":"list","data":[{"id":"nvidia/Nemotron-3.5-Embed-8B-NVFP4"}]}"#
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let svc = RegisteredService {
            config: ServiceConfig {
                id: "nemotron-embed".into(),
                name: Some("Nemotron Embed".into()),
                kind: ServiceKind::Http,
                category: Some("embeddings".into()),
                driver: ServiceDriver::Docker,
                container: Some("nemotron-embed".into()),
                node: Some("spark-2".into()),
                url: format!("http://127.0.0.1:{}", addr.port()),
                warn_on_flare_overlap: true,
                ..ServiceConfig::default()
            },
            source: "dynamic",
        };
        let st = probe_once(&svc, &HashMap::new()).await;
        assert_eq!(st.state, "ready");
        assert_eq!(st.http_status, Some(200));
        assert_eq!(st.models, vec!["nvidia/Nemotron-3.5-Embed-8B-NVFP4"]);
        assert!(st.latency_ms.is_some());
        task.abort();
    }

    #[tokio::test]
    async fn probes_comfy_service_and_preserves_torch_vram_in_comfy_state() {
        let app = Router::new()
            .route(
                "/system_stats",
                get(|| async {
                    r#"{"system":{"comfyui_version":"0.3.20","ram_total":128000,"ram_free":64000},"devices":[{"vram_total":96000,"vram_free":48000,"torch_vram_total":32000,"torch_vram_free":16000}]}"#
                }),
            )
            .route(
                "/queue",
                get(|| async { r#"{"queue_running":[["id1"]],"queue_pending":[]}"# }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let svc = RegisteredService {
            config: ServiceConfig {
                id: "comfy".into(),
                name: Some("ComfyUI".into()),
                kind: ServiceKind::Comfy,
                driver: ServiceDriver::Command,
                url: format!("http://127.0.0.1:{}", addr.port()),
                ..ServiceConfig::default()
            },
            source: "config",
        };
        let st = probe_once(&svc, &HashMap::new()).await;
        assert_eq!(st.state, "ready");
        assert_eq!(st.torch_vram_total, Some(32000));
        assert_eq!(st.torch_vram_free, Some(16000));
        assert!(st.busy);
        let legacy = st.to_comfy_state();
        assert_eq!(legacy.vram_total, Some(96000));
        assert_eq!(legacy.vram_free, Some(48000));
        assert_eq!(legacy.torch_vram_total, Some(32000));
        assert_eq!(legacy.torch_vram_free, Some(16000));
        assert_eq!(legacy.running, 1);
        task.abort();
    }

    #[test]
    fn parse_tcp_url_accepts_valid_and_rejects_invalid_endpoints() {
        assert_eq!(
            parse_tcp_url("tcp://127.0.0.1:6768"),
            Some(("127.0.0.1".into(), 6768))
        );
        assert_eq!(
            parse_tcp_url("  tcp://[::1]:6768  "),
            Some(("::1".into(), 6768))
        );
        assert_eq!(
            parse_tcp_url("tcp://spark-0:6768"),
            Some(("spark-0".into(), 6768))
        );
        assert_eq!(
            parse_tcp_url("tcp://0.0.0.0:6768"),
            Some(("127.0.0.1".into(), 6768))
        );
        assert_eq!(
            parse_tcp_url("tcp://*:6768"),
            Some(("127.0.0.1".into(), 6768))
        );
        assert_eq!(parse_tcp_url("tcp://[::]:6768"), Some(("::1".into(), 6768)));

        for bad in [
            "tcp://127.0.0.1",
            "tcp://127.0.0.1:0",
            "tcp://127.0.0.1:70000",
            "tcp://127.0.0.1:6768/health",
            "tcp://127.0.0.1:6768/",
            "tcp://127.0.0.1:6768?foo=1",
            "tcp://127.0.0.1:6768#frag",
            "tcp://user@127.0.0.1:6768",
            "tcp://::1:6768",
            "tcp://[]:6768",
            "tcp://[spark-0]:6768",
            "tcp://[127.0.0.1]:6768",
            "tcp://[:::]:6768",
            "tcp://:6768",
            "http://127.0.0.1:6768",
            "TCP://127.0.0.1:6768",
            "tcp://127.0.0.1 :6768",
            "tcp://127.0.0.1:6768\n",
        ] {
            assert!(
                parse_tcp_url(bad).is_none(),
                "expected parse_tcp_url to reject '{bad}'"
            );
        }
    }

    #[test]
    fn validates_tcp_service_config_and_enforces_http_api_restrictions() {
        let tcp_ok = ServiceConfig {
            id: "orca-server".into(),
            kind: ServiceKind::Tcp,
            driver: ServiceDriver::Systemd,
            unit: Some("orca-server.service".into()),
            systemd_user: true,
            url: "tcp://127.0.0.1:6768".into(),
            stop_on_quiet_hours: false,
            ..ServiceConfig::default()
        };
        assert!(validate_service_config(&tcp_ok, false).is_ok());

        // Rejects http:// for kind = "tcp".
        let tcp_http_url = ServiceConfig {
            url: "http://127.0.0.1:6768".into(),
            ..tcp_ok.clone()
        };
        assert!(validate_service_config(&tcp_http_url, false).is_err());

        // Rejects tcp:// for kind = "http" and kind = "comfy".
        let http_tcp_url = ServiceConfig {
            kind: ServiceKind::Http,
            ..tcp_ok.clone()
        };
        assert!(validate_service_config(&http_tcp_url, false).is_err());
        let comfy_tcp_url = ServiceConfig {
            kind: ServiceKind::Comfy,
            ..tcp_ok.clone()
        };
        assert!(validate_service_config(&comfy_tcp_url, false).is_err());

        // Rejects non-empty health_path on kind = "tcp"; accepts empty or None.
        let tcp_with_hp = ServiceConfig {
            health_path: Some("/health".into()),
            ..tcp_ok.clone()
        };
        assert!(validate_service_config(&tcp_with_hp, false).is_err());
        let tcp_empty_hp = ServiceConfig {
            health_path: Some("   ".into()),
            ..tcp_ok.clone()
        };
        assert!(validate_service_config(&tcp_empty_hp, false).is_ok());

        // Preserves HTTP API restrictions against command driver and system-level systemd.
        let tcp_cmd = ServiceConfig {
            driver: ServiceDriver::Command,
            unit: None,
            start: vec!["/usr/local/bin/orca".into()],
            ..tcp_ok.clone()
        };
        assert!(validate_service_config(&tcp_cmd, false).is_err());
        assert!(validate_service_config(&tcp_cmd, true).is_ok());

        let tcp_sys_systemd = ServiceConfig {
            systemd_user: false,
            ..tcp_ok.clone()
        };
        assert!(validate_service_config(&tcp_sys_systemd, false).is_err());
        assert!(validate_service_config(&tcp_sys_systemd, true).is_ok());

        // Accepts http://, https://, and tcp:// public_url for tcp; rejects tcp:// public_url for http.
        for pub_url in [
            "https://orca.example.com",
            "http://198.51.100.10:6768",
            "tcp://198.51.100.10:6768",
        ] {
            let cfg = ServiceConfig {
                public_url: Some(pub_url.into()),
                ..tcp_ok.clone()
            };
            assert!(
                validate_service_config(&cfg, false).is_ok(),
                "expected public_url '{pub_url}' to be accepted for tcp service"
            );
        }
        let http_bad_pub = ServiceConfig {
            id: "embed".into(),
            kind: ServiceKind::Http,
            driver: ServiceDriver::Monitor,
            url: "http://127.0.0.1:8010".into(),
            public_url: Some("tcp://127.0.0.1:8010".into()),
            ..ServiceConfig::default()
        };
        assert!(validate_service_config(&http_bad_pub, false).is_err());
    }

    #[tokio::test]
    async fn probes_tcp_service_ready_stopped_and_starting_with_pid_file() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let pid_path = std::env::temp_dir().join(format!(
            "chaldea-tcp-probe-test-{}-{}.pid",
            std::process::id(),
            port
        ));

        let mut svc = RegisteredService {
            config: ServiceConfig {
                id: "orca-server".into(),
                name: Some("Orca Server".into()),
                kind: ServiceKind::Tcp,
                category: Some("dev".into()),
                driver: ServiceDriver::Systemd,
                unit: Some("orca-server.service".into()),
                url: format!("tcp://127.0.0.1:{port}"),
                stop_on_quiet_hours: false,
                ..ServiceConfig::default()
            },
            source: "dynamic",
        };

        // 1. Live listener -> ready with latency_ms and no http_status.
        let st = probe_once(&svc, &HashMap::new()).await;
        assert_eq!(st.state, "ready");
        assert_eq!(st.kind, "tcp");
        assert!(!st.stop_on_quiet_hours);
        assert!(st.latency_ms.is_some());
        assert!(st.http_status.is_none());

        // 1b. Case-insensitive `orbit_addrs` hostname resolution works for TCP probes.
        let mut orbit_svc = svc.clone();
        orbit_svc.config.url = format!("tcp://spark-0:{port}");
        let orbit_addrs = HashMap::from([("SPARK-0".to_owned(), "127.0.0.1".to_owned())]);
        let st_orbit = probe_once(&orbit_svc, &orbit_addrs).await;
        assert_eq!(st_orbit.state, "ready");
        assert!(st_orbit.latency_ms.is_some());

        // 2. Closed port (reserved via a bound non-listening socket so parallel tests never
        //    recycle the ephemeral port) -> stopped.
        drop(listener);
        let reserved_closed = tokio::net::TcpSocket::new_v4().unwrap();
        reserved_closed
            .bind("127.0.0.1:0".parse().unwrap())
            .unwrap();
        let closed_port = reserved_closed.local_addr().unwrap().port();
        svc.config.url = format!("tcp://127.0.0.1:{closed_port}");
        let st = probe_once(&svc, &HashMap::new()).await;
        assert_eq!(st.state, "stopped");
        assert!(st.latency_ms.is_none());
        assert!(st.http_status.is_none());

        // 3. Closed port with live local pid_file -> starting.
        std::fs::write(&pid_path, std::process::id().to_string()).unwrap();
        svc.config.pid_file = Some(pid_path.clone());
        let st = probe_once(&svc, &HashMap::new()).await;
        assert_eq!(st.state, "starting");
        let _ = std::fs::remove_file(&pid_path);
        drop(reserved_closed);
    }

    #[test]
    fn service_status_deserializes_legacy_payload_without_stop_on_quiet_hours() {
        let raw = r#"{
            "id": "embed-2",
            "name": "Nemotron Embed",
            "kind": "http",
            "driver": "docker",
            "node": "spark-2",
            "url": "http://192.0.2.12:8010",
            "source": "dynamic",
            "warn_on_flare_overlap": true,
            "state": "ready",
            "running": 0,
            "pending": 0,
            "busy": false,
            "checked_at": 1
        }"#;
        let parsed: ServiceStatus = serde_json::from_str(raw).unwrap();
        assert!(parsed.stop_on_quiet_hours);
    }
    #[test]
    fn rejects_traversal_and_sensitive_service_log_paths_and_http_extra_fields() {
        // Unsafe log paths are rejected (traversal, relative, sensitive system/home paths).
        for bad in [
            "relative/comfy.log",
            "/tmp/../etc/passwd",
            "~/../secret.log",
            "/etc/shadow",
            "/etc/./shadow",
            "///etc/shadow",
            "/etc/shadow-",
            "/etc/gshadow",
            "/etc/sudoers",
            "/etc/sudoers.d/chaldea",
            "/root/.ssh/authorized_keys",
            "/root/./.ssh/authorized_keys",
            "/proc/self/environ",
            "~/.ssh/authorized_keys",
            "~/.config/chaldea/keys.toml",
            "~/.netrc",
            "~/.cache/huggingface/token",
        ] {
            assert!(
                validate_service_log_path(Path::new(bad)).is_err(),
                "expected log path '{bad}' to be rejected"
            );
        }
        // Normal operator paths remain valid.
        for ok in ["/var/log/comfyui.log", "~/ComfyUI/comfyui.log"] {
            assert!(
                validate_service_log_path(Path::new(ok)).is_ok(),
                "expected log path '{ok}' to be accepted"
            );
        }

        // HTTP registration rejects any non-empty log/start/stop/pid_file fields with 400/error.
        let base = ServiceConfig {
            id: "http-svc".into(),
            kind: ServiceKind::Http,
            driver: ServiceDriver::Docker,
            container: Some("http-svc".into()),
            url: "http://192.0.2.20:8010".into(),
            ..ServiceConfig::default()
        };
        assert!(validate_service_config(&base, false).is_ok());
        for mutated in [
            ServiceConfig {
                log: Some(PathBuf::from("/var/log/svc.log")),
                ..base.clone()
            },
            ServiceConfig {
                pid_file: Some(PathBuf::from("/tmp/svc.pid")),
                ..base.clone()
            },
            ServiceConfig {
                start: vec!["/bin/true".into()],
                ..base.clone()
            },
            ServiceConfig {
                stop: vec!["/bin/true".into()],
                ..base.clone()
            },
        ] {
            assert!(
                validate_service_config(&mutated, false).is_err(),
                "HTTP registration must reject non-empty log/start/stop/pid_file"
            );
            assert!(
                validate_service_config(&mutated, true).is_ok(),
                "local config may keep optional fields for non-command drivers"
            );
        }
    }

    #[test]
    fn config_service_with_invalid_log_is_preserved_with_logging_disabled() {
        let dir =
            std::env::temp_dir().join(format!("chaldea-svc-log-preserve-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = ServiceConfig {
            id: "keeper".into(),
            kind: ServiceKind::Http,
            driver: ServiceDriver::Docker,
            container: Some("keeper".into()),
            url: "http://192.0.2.20:8020".into(),
            log: Some(PathBuf::from("/etc/shadow")),
            ..ServiceConfig::default()
        };
        let reg = ServiceRegistry::open(None, &[cfg], dir.clone());
        let list = reg.list_configs();
        let kept = list
            .iter()
            .find(|r| r.config.id == "keeper")
            .expect("config service with rejected log must remain registered");
        assert!(kept.config.log.is_none(), "rejected log must be cleared");
        assert!(reg.get("keeper").is_some());

        // Dynamically persisted services.json entries with an invalid log are also preserved
        // with logging disabled instead of disappearing from the registry.
        let bad_dyn = ServiceConfig {
            id: "dyn-keeper".into(),
            kind: ServiceKind::Http,
            driver: ServiceDriver::Docker,
            container: Some("dyn-keeper".into()),
            url: "http://192.0.2.20:8021".into(),
            log: Some(PathBuf::from("logs/relative.log")),
            ..ServiceConfig::default()
        };
        let dyn_path = dir.join(DYNAMIC_FILE);
        std::fs::write(
            &dyn_path,
            serde_json::to_string_pretty(&vec![bad_dyn]).unwrap(),
        )
        .unwrap();
        let reg2 = ServiceRegistry::open(None, &[], dir.clone());
        let dyn_list = reg2.list_configs();
        let kept_dyn = dyn_list
            .iter()
            .find(|r| r.config.id == "dyn-keeper")
            .expect("dynamic service with rejected log must remain registered");
        assert!(kept_dyn.config.log.is_none());

        // A symlink log path resolving to a sensitive file is refused at use time.
        let link = dir.join("comfy.log");
        #[cfg(unix)]
        std::os::unix::fs::symlink("/etc/passwd", &link).unwrap();
        let resolved_local = resolve_validated_log_path(&link, true).unwrap();
        assert_eq!(
            resolved_local, link,
            "local resolution must return the non-canonical path so rotating symlinks work"
        );
        // Remote paths are not canonicalized against the controller filesystem.
        let dir_link = dir.join("dir-link");
        let dir_target = dir.join("dir-target");
        std::fs::create_dir_all(&dir_target).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&dir_target, &dir_link).unwrap();
        let remote_log = dir_link.join("svc.log");
        let resolved_remote = resolve_validated_log_path(&remote_log, false).unwrap();
        assert_eq!(resolved_remote, remote_log);
        if Path::new("/etc/shadow").exists() {
            let link_shadow = dir.join("shadow.log");
            #[cfg(unix)]
            std::os::unix::fs::symlink("/etc/shadow", &link_shadow).unwrap();
            assert!(resolve_validated_log_path(&link_shadow, true).is_err());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exhaustive_lifecycle_words_and_node_wrapping_matrix() {
        let local_host = crate::sys::hostname_short();
        let remote_node = "spark-2";

        let mut ssh_cfg = SshConfig {
            enabled: true,
            user: Some("operator".into()),
            ..SshConfig::default()
        };
        ssh_cfg
            .nodes
            .insert(remote_node.into(), "spark-2-fabric".into());
        let orbit_addrs = HashMap::from([(remote_node.to_owned(), "198.51.100.12".to_owned())]);

        let expected_ssh_targets = [
            "operator@spark-2-fabric",
            "operator@spark-2",
            "operator@198.51.100.12",
        ];

        // Exhaustive driver list — compile-time checked via exhaustive `match` below so any new
        // `ServiceDriver` variant must be added here.
        let driver_matrix: &[(&str, ServiceDriver, ServiceConfig)] = &[
            (
                "docker_basic",
                ServiceDriver::Docker,
                ServiceConfig {
                    id: "nemotron-embed".into(),
                    driver: ServiceDriver::Docker,
                    container: Some("  nemotron-embed_01.v2  ".into()),
                    url: "http://198.51.100.12:8010".into(),
                    ..ServiceConfig::default()
                },
            ),
            (
                "systemd_user",
                ServiceDriver::Systemd,
                ServiceConfig {
                    id: "kokoro-tts".into(),
                    driver: ServiceDriver::Systemd,
                    unit: Some("  kokoro-tts@0.service  ".into()),
                    systemd_user: true,
                    url: "http://198.51.100.12:8880".into(),
                    ..ServiceConfig::default()
                },
            ),
            (
                "systemd_system",
                ServiceDriver::Systemd,
                ServiceConfig {
                    id: "orca-sys".into(),
                    driver: ServiceDriver::Systemd,
                    unit: Some("orca-server.service".into()),
                    systemd_user: false,
                    url: "tcp://198.51.100.12:6768".into(),
                    ..ServiceConfig::default()
                },
            ),
            (
                "command_with_metacharacters",
                ServiceDriver::Command,
                ServiceConfig {
                    id: "custom-svc".into(),
                    driver: ServiceDriver::Command,
                    start: vec![
                        "/usr/local/bin/svc-ctl".into(),
                        "--dir".into(),
                        "/mnt/my models/it's; $(id)".into(),
                        "--tag=`whoami`".into(),
                    ],
                    stop: vec![
                        "/usr/local/bin/svc-ctl".into(),
                        "stop".into(),
                        "arg with spaces & 'quotes'".into(),
                    ],
                    url: "http://198.51.100.12:9000".into(),
                    ..ServiceConfig::default()
                },
            ),
            (
                "monitor_readonly",
                ServiceDriver::Monitor,
                ServiceConfig {
                    id: "health-only".into(),
                    driver: ServiceDriver::Monitor,
                    url: "http://198.51.100.12:7575".into(),
                    ..ServiceConfig::default()
                },
            ),
        ];

        for (case_name, driver, cfg) in driver_matrix {
            assert_eq!(cfg.driver, *driver, "case '{case_name}' driver mismatch");

            for start in [true, false] {
                let verb = if start { "start" } else { "stop" };
                let res = lifecycle_words(cfg, start);

                let expected: Option<Vec<String>> = match driver {
                    ServiceDriver::Docker => Some(vec![
                        "docker".into(),
                        verb.into(),
                        "nemotron-embed_01.v2".into(),
                    ]),
                    ServiceDriver::Systemd => {
                        if cfg.systemd_user {
                            Some(vec![
                                "systemctl".into(),
                                "--user".into(),
                                verb.into(),
                                "kokoro-tts@0.service".into(),
                            ])
                        } else {
                            Some(vec![
                                "systemctl".into(),
                                verb.into(),
                                "orca-server.service".into(),
                            ])
                        }
                    }
                    ServiceDriver::Command => Some(if start {
                        cfg.start.clone()
                    } else {
                        cfg.stop.clone()
                    }),
                    ServiceDriver::Monitor => None,
                };

                if !start {
                    assert_eq!(
                        is_stoppable(cfg),
                        expected.is_some(),
                        "case '{case_name}' is_stoppable must match lifecycle_words(cfg, false)"
                    );
                }

                let Some(expected_words) = expected else {
                    let err = res.expect_err("Monitor driver must reject lifecycle actions");
                    assert!(
                        err.contains("monitor") && err.contains(verb),
                        "unexpected Monitor error for {verb}: {err}"
                    );
                    continue;
                };

                let words = res.unwrap_or_else(|e| {
                    panic!("case '{case_name}' ({verb}) failed unexpectedly: {e}")
                });
                assert_eq!(words, expected_words, "case '{case_name}' ({verb}) words");

                // Local node wrapping: runs program directly without ssh and preserves argv verbatim.
                for local_alias in [local_host.as_str(), "localhost", "127.0.0.1"] {
                    let local_cands =
                        wrap_for_node_candidates(local_alias, &words, &ssh_cfg, &orbit_addrs)
                            .unwrap_or_else(|e| {
                                panic!("local wrap failed for '{case_name}' ({local_alias}): {e}")
                            });
                    assert_eq!(local_cands.len(), 1);
                    let (cmd, display) = &local_cands[0];
                    let std_cmd = cmd.as_std();
                    assert_eq!(
                        std_cmd.get_program().to_string_lossy(),
                        words[0],
                        "local node '{local_alias}' must invoke binary directly without ssh"
                    );
                    let actual_args: Vec<String> = std_cmd
                        .get_args()
                        .map(|a| a.to_string_lossy().into_owned())
                        .collect();
                    assert_eq!(actual_args, &words[1..]);
                    assert_eq!(display, &words.join(" "));
                }

                // Remote node wrapping: wraps in hardened non-interactive SSH across all candidates
                // in priority order (`[ssh.nodes]` alias -> hostname -> `orbit.toml` IP) with `--`
                // option terminator and POSIX-safe shell quoting.
                let remote_cands =
                    wrap_for_node_candidates(remote_node, &words, &ssh_cfg, &orbit_addrs)
                        .unwrap_or_else(|e| {
                            panic!("remote wrap failed for '{case_name}' ({verb}): {e}")
                        });
                assert_eq!(remote_cands.len(), expected_ssh_targets.len());
                let expected_remote_cmd = crate::util::shell_join(&words);
                for ((cmd, display), expected_target) in
                    remote_cands.iter().zip(expected_ssh_targets.iter())
                {
                    let std_cmd = cmd.as_std();
                    assert_eq!(std_cmd.get_program().to_string_lossy(), "ssh");
                    let args: Vec<String> = std_cmd
                        .get_args()
                        .map(|a| a.to_string_lossy().into_owned())
                        .collect();
                    assert_eq!(
                        args,
                        vec![
                            "-n",
                            "-o",
                            "BatchMode=yes",
                            "-o",
                            "ConnectTimeout=5",
                            "-o",
                            "StrictHostKeyChecking=accept-new",
                            "-o",
                            "ServerAliveInterval=15",
                            "-o",
                            "ServerAliveCountMax=3",
                            "--",
                            *expected_target,
                            expected_remote_cmd.as_str(),
                        ],
                        "case '{case_name}' ({verb}) SSH argv mismatch"
                    );
                    assert_eq!(
                        display,
                        &format!("ssh -- {expected_target} {expected_remote_cmd}")
                    );
                }

                // Verify shell-quoting safety end-to-end with `/bin/sh`: evaluating the quoted
                // remote words as positional arguments recovers the exact original argv without
                // executing `$(id)`, `` `whoami` ``, or `;` metacharacters.
                if matches!(driver, ServiceDriver::Command) {
                    let probe = format!("set -- {expected_remote_cmd}; printf '%s\\0' \"$@\"");
                    let out = std::process::Command::new("/bin/sh")
                        .args(["-c", &probe])
                        .output()
                        .expect("run /bin/sh quoting verification");
                    assert!(out.status.success(), "sh quoting probe failed: {out:?}");
                    let recovered: Vec<String> = out
                        .stdout
                        .split(|b| *b == 0)
                        .filter(|s| !s.is_empty())
                        .map(|s| String::from_utf8(s.to_vec()).unwrap())
                        .collect();
                    assert_eq!(
                        recovered, words,
                        "shell_join must preserve exact argv tokens without expansion"
                    );
                }
            }
        }

        // Negative / rejection matrix for `lifecycle_words` across every invalid driver input.
        let long_name = "a".repeat(129);
        let invalid_docker_names: &[Option<&str>] = &[
            None,
            Some(""),
            Some("   "),
            Some("-leading-dash"),
            Some("../escape"),
            Some("foo;rm -rf /"),
            Some("has space"),
            Some(long_name.as_str()),
        ];
        for container in invalid_docker_names {
            let cfg = ServiceConfig {
                id: "bad-docker".into(),
                driver: ServiceDriver::Docker,
                container: container.map(str::to_owned),
                ..ServiceConfig::default()
            };
            assert!(
                lifecycle_words(&cfg, true).is_err(),
                "docker start must reject container {container:?}"
            );
            assert!(
                lifecycle_words(&cfg, false).is_err(),
                "docker stop must reject container {container:?}"
            );
            assert!(!is_stoppable(&cfg));
        }

        let invalid_systemd_units: &[Option<&str>] = &[
            None,
            Some(""),
            Some("   "),
            Some("-leading-dash.service"),
            Some("../evil.service"),
            Some("foo;id"),
            Some("bad unit.service"),
            Some(long_name.as_str()),
        ];
        for systemd_user in [true, false] {
            for unit in invalid_systemd_units {
                let cfg = ServiceConfig {
                    id: "bad-systemd".into(),
                    driver: ServiceDriver::Systemd,
                    unit: unit.map(str::to_owned),
                    systemd_user,
                    ..ServiceConfig::default()
                };
                assert!(
                    lifecycle_words(&cfg, true).is_err(),
                    "systemd(user={systemd_user}) start must reject unit {unit:?}"
                );
                assert!(
                    lifecycle_words(&cfg, false).is_err(),
                    "systemd(user={systemd_user}) stop must reject unit {unit:?}"
                );
                assert!(!is_stoppable(&cfg));
            }
        }

        // Command driver partial/empty/blank word rejection.
        let cmd_start_only = ServiceConfig {
            id: "cmd-start-only".into(),
            driver: ServiceDriver::Command,
            start: vec!["/usr/local/bin/start".into()],
            stop: vec![],
            ..ServiceConfig::default()
        };
        assert_eq!(
            lifecycle_words(&cmd_start_only, true).unwrap(),
            vec!["/usr/local/bin/start"]
        );
        assert!(lifecycle_words(&cmd_start_only, false).is_err());
        assert!(!is_stoppable(&cmd_start_only));

        let cmd_stop_only = ServiceConfig {
            id: "cmd-stop-only".into(),
            driver: ServiceDriver::Command,
            start: vec![],
            stop: vec!["/usr/local/bin/stop".into()],
            ..ServiceConfig::default()
        };
        assert!(lifecycle_words(&cmd_stop_only, true).is_err());
        assert_eq!(
            lifecycle_words(&cmd_stop_only, false).unwrap(),
            vec!["/usr/local/bin/stop"]
        );
        assert!(is_stoppable(&cmd_stop_only));

        for blank_words in [
            vec!["".to_owned()],
            vec!["   ".to_owned(), "--arg".to_owned()],
        ] {
            let cfg_blank = ServiceConfig {
                id: "cmd-blank".into(),
                driver: ServiceDriver::Command,
                start: blank_words.clone(),
                stop: blank_words,
                ..ServiceConfig::default()
            };
            assert!(lifecycle_words(&cfg_blank, true).is_err());
            assert!(lifecycle_words(&cfg_blank, false).is_err());
            assert!(!is_stoppable(&cfg_blank));
        }

        // `wrap_for_node_candidates` rejects empty/blank argv and missing SSH targets.
        assert!(wrap_for_node_candidates(remote_node, &[], &ssh_cfg, &orbit_addrs).is_err());
        assert!(
            wrap_for_node_candidates(remote_node, &["".into()], &ssh_cfg, &orbit_addrs).is_err()
        );
        assert!(
            wrap_for_node_candidates(
                "",
                &["docker".into(), "start".into(), "app".into()],
                &SshConfig::default(),
                &HashMap::new()
            )
            .is_err()
        );

        // `build_log_source` parity check across drivers (Monitor rejected; remote Docker/Systemd
        // prefer orbit.toml IP with `-tt` and `--`).
        let mon_cfg = ServiceConfig {
            id: "mon".into(),
            driver: ServiceDriver::Monitor,
            node: Some(remote_node.into()),
            ..ServiceConfig::default()
        };
        assert!(build_log_source(&mon_cfg, &ssh_cfg, &orbit_addrs).is_err());

        for (systemd_user, expected_remote_log) in [
            (
                true,
                "journalctl --user -u kokoro-tts.service -n 200 -f --no-pager",
            ),
            (
                false,
                "journalctl -u kokoro-tts.service -n 200 -f --no-pager",
            ),
        ] {
            let sys_cfg = ServiceConfig {
                id: "kokoro".into(),
                driver: ServiceDriver::Systemd,
                node: Some(remote_node.into()),
                unit: Some("kokoro-tts.service".into()),
                systemd_user,
                ..ServiceConfig::default()
            };
            let LogSource::Command(cmd) =
                build_log_source(&sys_cfg, &ssh_cfg, &orbit_addrs).unwrap()
            else {
                panic!("expected Command log source for remote systemd");
            };
            let args: Vec<String> = cmd
                .as_std()
                .get_args()
                .map(|a| a.to_string_lossy().into_owned())
                .collect();
            assert_eq!(args.first().map(String::as_str), Some("-tt"));
            assert_eq!(
                args.get(args.len() - 3..),
                Some(
                    [
                        "--".to_owned(),
                        "operator@198.51.100.12".to_owned(),
                        expected_remote_log.to_owned()
                    ]
                    .as_slice()
                )
            );
        }
    }
}
