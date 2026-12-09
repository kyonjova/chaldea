//! Multi-node auxiliary GPU service registry (`[[service]]` + dynamic `services.json`).
//!
//! Supports three lifecycle drivers (`docker`, `systemd`, `command`) plus read-only `monitor`,
//! running locally on the Orbit controller or over SSH on peer Spark nodes, with HTTP probing
//! (`kind = "comfy"` for queue/busy awareness, or `kind = "http"` for `/health` & `/v1/models`).

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;

use crate::config::{ComfyConfig, ServiceConfig, ServiceDriver, ServiceKind, SshConfig};
use crate::metrics::Store;
use crate::prom::parse_http_url;

const PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
const POLL_INTERVAL: Duration = Duration::from_secs(2);
const DYNAMIC_FILE: &str = "services.json";
const MAX_DYNAMIC_SERVICES: usize = 64;
const MAX_PROBE_BYTES: u64 = 1024 * 1024;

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

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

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
    if !(cfg.url.starts_with("http://") || cfg.url.starts_with("https://"))
        || parse_http_url(&cfg.url).is_none()
    {
        return Err(format!(
            "invalid service url '{}' (must be a valid http:// or https:// URL)",
            cfg.url
        ));
    }
    if let Some(pub_url) = &cfg.public_url
        && parse_http_url(pub_url).is_none()
    {
        return Err(format!("invalid public_url '{pub_url}'"));
    }
    if let Some(node) = cfg.node.as_deref().map(str::trim).filter(|s| !s.is_empty())
        && !is_valid_node(node)
    {
        return Err(format!("invalid node name '{node}'"));
    }
    if let Some(path) = cfg.health_path.as_deref()
        && !is_valid_health_path(path)
    {
        return Err(format!(
            "invalid health_path '{path}' (must start with '/')"
        ));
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
            if cfg.start.is_empty() {
                return Err("driver 'command' requires a non-empty start command".into());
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
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    std::fs::create_dir_all(state_dir)
        .map_err(|e| format!("cannot create {}: {e}", state_dir.display()))?;
    let path = state_dir.join(DYNAMIC_FILE);
    let mut nonce = [0u8; 8];
    let _ = getrandom::fill(&mut nonce);
    let hex_nonce: String = nonce.iter().map(|b| format!("{b:02x}")).collect();
    let tmp = state_dir.join(format!(
        "{DYNAMIC_FILE}.{}.{hex_nonce}.tmp",
        std::process::id()
    ));
    let body = serde_json::to_string_pretty(list)
        .map_err(|e| format!("cannot serialize services: {e}"))?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| format!("cannot create {}: {e}", tmp.display()))?;
    if let Err(e) = file
        .write_all(format!("{body}\n").as_bytes())
        .and_then(|()| file.sync_all())
        .and_then(|()| std::fs::rename(&tmp, &path))
    {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("cannot replace {}: {e}", path.display()));
    }
    Ok(())
}

impl RegistryInner {
    fn sync_dynamic_from_disk(&mut self) {
        let current_stamp = dynamic_file_stamp(&self.state_dir);
        if current_stamp == self.dynamic_stamp {
            return;
        }
        let mut reloaded = BTreeMap::new();
        for svc in load_dynamic_file(&self.state_dir) {
            if !self.static_entries.contains_key(&svc.id)
                && validate_service_config(&svc, true).is_ok()
            {
                reloaded.insert(svc.id.clone(), svc);
            }
        }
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
        for svc in configured {
            if validate_service_config(svc, true).is_ok() {
                static_entries.insert(svc.id.clone(), svc.clone());
            } else if tracing::dispatcher::has_been_set() {
                tracing::warn!(service_id = %svc.id, "ignoring invalid [[service]] entry");
            } else {
                eprintln!("uplink: ignoring invalid [[service]] entry '{}'", svc.id);
            }
        }
        let mut dynamic_entries = BTreeMap::new();
        let dynamic_stamp = dynamic_file_stamp(&state_dir);
        for svc in load_dynamic_file(&state_dir) {
            if !static_entries.contains_key(&svc.id) && validate_service_config(&svc, true).is_ok()
            {
                dynamic_entries.insert(svc.id.clone(), svc);
            }
        }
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

pub fn is_local_node(node: &str) -> bool {
    let trimmed = node.trim();
    if trimmed.eq_ignore_ascii_case("localhost") || trimmed == "127.0.0.1" || trimmed == "::1" {
        return true;
    }
    let local = crate::sys::hostname_short();
    let short = trimmed.split('.').next().unwrap_or(trimmed);
    short.eq_ignore_ascii_case(&local)
}

fn default_status(cfg: &ServiceConfig, source: &str) -> ServiceStatus {
    ServiceStatus {
        id: cfg.id.clone(),
        name: cfg.name.clone().unwrap_or_else(|| cfg.id.clone()),
        kind: cfg.kind.as_str().to_owned(),
        category: cfg.category.clone(),
        driver: cfg.driver.as_str().to_owned(),
        node: effective_node(cfg),
        url: cfg.public_url.clone().unwrap_or_else(|| cfg.url.clone()),
        source: source.to_owned(),
        warn_on_flare_overlap: cfg.warn_on_flare_overlap,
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
        last_error: None,
        checked_at: 0,
    }
}

fn decode_chunked(mut data: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let crlf = data.windows(2).position(|w| w == b"\r\n")?;
        let size_str = std::str::from_utf8(&data[..crlf])
            .ok()?
            .split(';')
            .next()?
            .trim();
        let size = usize::from_str_radix(size_str, 16).ok()?;
        data = &data[crlf + 2..];
        if size == 0 {
            break;
        }
        if data.len() < size {
            return None;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size..];
        if data.starts_with(b"\r\n") {
            data = &data[2..];
        }
    }
    Some(out)
}

async fn http_get_raw(host: &str, port: u16, path: &str) -> Result<(u16, String, u64), String> {
    let started = Instant::now();
    tokio::time::timeout(PROBE_TIMEOUT, async {
        let host_hdr = crate::prom::format_host_header(host, port);
        let mut stream = TcpStream::connect((host, port))
            .await
            .map_err(|e| format!("connect {host_hdr}: {e}"))?;
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {host_hdr}\r\nAccept: application/json, */*\r\nConnection: close\r\n\r\n"
        );
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| format!("write {host_hdr}: {e}"))?;
        let mut raw = Vec::with_capacity(4096);
        stream
            .take(MAX_PROBE_BYTES)
            .read_to_end(&mut raw)
            .await
            .map_err(|e| format!("read {host_hdr}: {e}"))?;
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or_else(|| "malformed HTTP response".to_owned())?;
        let header_str = std::str::from_utf8(&raw[..split])
            .map_err(|_| "non-UTF-8 HTTP headers".to_owned())?;
        let code = header_str
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .ok_or_else(|| "missing HTTP status code".to_owned())?;
        let body_bytes = &raw[split + 4..];
        let is_chunked = header_str.lines().any(|l| {
            let lower = l.to_ascii_lowercase();
            lower.starts_with("transfer-encoding:") && lower.contains("chunked")
        });
        let text = if is_chunked {
            let decoded =
                decode_chunked(body_bytes).ok_or_else(|| "malformed chunked body".to_owned())?;
            String::from_utf8_lossy(&decoded).into_owned()
        } else {
            String::from_utf8_lossy(body_bytes).into_owned()
        };
        Ok((code, text, started.elapsed().as_millis() as u64))
    })
    .await
    .map_err(|_| "probe timed out".to_owned())?
}

async fn https_get_via_curl(
    host: &str,
    port: u16,
    path: &str,
) -> Result<(u16, String, u64), String> {
    let started = Instant::now();
    let host_hdr = crate::prom::format_host_header(host, port);
    let url = format!("https://{host_hdr}{path}");
    let out = tokio::time::timeout(
        PROBE_TIMEOUT,
        Command::new("curl")
            .args([
                "-skS",
                "--max-time",
                "2",
                "-H",
                "Accept: application/json, */*",
                "-w",
                "\n%{http_code}",
                "--",
                &url,
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| "probe timed out".to_owned())?
    .map_err(|e| format!("cannot run curl for https probe: {e}"))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        return Err(if err.is_empty() {
            format!("https probe failed ({})", out.status)
        } else {
            err
        });
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    let (body, code_str) = raw
        .rsplit_once('\n')
        .ok_or_else(|| "malformed curl status output".to_owned())?;
    let code: u16 = code_str
        .trim()
        .parse()
        .map_err(|_| format!("invalid HTTP status '{}'", code_str.trim()))?;
    Ok((code, body.to_owned(), started.elapsed().as_millis() as u64))
}

async fn http_or_https_get(
    use_https: bool,
    host: &str,
    port: u16,
    path: &str,
) -> Result<(u16, String, u64), String> {
    if use_https {
        https_get_via_curl(host, port, path).await
    } else {
        http_get_raw(host, port, path).await
    }
}

fn pid_alive(path: &Path) -> bool {
    let Ok(text) = std::fs::read_to_string(path) else {
        return false;
    };
    let Ok(pid) = text.trim().parse::<u32>() else {
        return false;
    };
    if pid == 0 {
        return false;
    }
    match std::fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(cmdline) => !cmdline.is_empty(),
        Err(_) => false,
    }
}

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

/// Probe one service once over HTTP (mapping node hostnames via `orbit_addrs` when present).
pub async fn probe_once(
    svc: &RegisteredService,
    orbit_addrs: &HashMap<String, String>,
) -> ServiceStatus {
    let cfg = &svc.config;
    let mut status = default_status(cfg, svc.source);
    status.checked_at = now_millis();

    let use_https = cfg.url.starts_with("https://");
    let Some((raw_host, port)) = parse_http_url(&cfg.url) else {
        status.last_error = Some(format!("invalid url '{}'", cfg.url));
        return status;
    };
    let host = if raw_host != "127.0.0.1" && raw_host != "localhost" {
        orbit_addrs.get(&raw_host).cloned().unwrap_or(raw_host)
    } else {
        raw_host
    };

    match cfg.kind {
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
                    let starting = is_local_node(&status.node)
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
                    let starting = is_local_node(&status.node)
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
            if words.is_empty() {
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
    let mut cmd = Command::new("ssh");
    if allocate_pty {
        cmd.arg("-tt");
    }
    cmd.args([
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=5",
        "-o",
        "ServerAliveInterval=5",
        "-o",
        "ServerAliveCountMax=2",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "--",
        target,
        remote,
    ])
    .stdin(Stdio::null())
    .kill_on_drop(true);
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
    if is_local_node(node) {
        let mut cmd = Command::new(prog);
        cmd.args(args).stdin(Stdio::null()).kill_on_drop(true);
        return Ok(vec![(cmd, words.join(" "))]);
    }
    let candidates = crate::ssh::candidate_targets(node, ssh, orbit_addrs);
    if candidates.is_empty() {
        return Err(format!("no SSH target available for node '{node}'"));
    }
    let remote = crate::maint::shell_join(words);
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
    if is_local_node(node) {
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
    let remote = crate::maint::shell_join(words);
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
            if is_local_node(&node) {
                if !log_path.exists() {
                    return Err(format!("log file {} does not exist", log_path.display()));
                }
                Ok(LogSource::LocalFile(log_path.clone()))
            } else {
                let words = vec![
                    "tail".into(),
                    "-n".into(),
                    "200".into(),
                    "-F".into(),
                    log_path.display().to_string(),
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

/// Background 2 s poller probing every registered service and publishing into [`Store`].
pub async fn supervise(
    registry: Arc<ServiceRegistry>,
    orbit_config: Option<PathBuf>,
    store: Arc<Store>,
) {
    loop {
        let list = registry.list_configs();
        if !list.is_empty() {
            let orbit_addrs = crate::ssh::load_orbit_addresses(orbit_config.as_deref());
            let mut latest = Vec::with_capacity(list.len());
            for svc in &list {
                let st = probe_once(svc, &orbit_addrs).await;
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
}
