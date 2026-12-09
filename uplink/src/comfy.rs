//! ComfyUI HTTP state poller (`/system_stats`, `/queue`, and optional pid file).
//!
//! Runs only when `[comfy]` is configured in `uplink.toml`. Uplink drives the operator's `comfy`
//! script for start/stop and reads live state directly from ComfyUI's own HTTP API.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde_json::Value;

use crate::config::ComfyConfig;
use crate::metrics::Store;

const PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
const POLL_INTERVAL: Duration = Duration::from_secs(2);
const MAX_COMFY_PROBE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ComfyState {
    /// `stopped`, `starting`, or `ready`.
    pub state: &'static str,
    pub url: String,
    pub version: Option<String>,
    pub running: u64,
    pub pending: u64,
    pub busy: bool,
    pub ram_total: Option<u64>,
    pub ram_free: Option<u64>,
    pub vram_total: Option<u64>,
    pub vram_free: Option<u64>,
    pub torch_vram_total: Option<u64>,
    pub torch_vram_free: Option<u64>,
    /// Unix milliseconds when this reading was taken.
    pub checked_at: u64,
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

async fn http_get_json(url: &str, path: &str) -> Option<Value> {
    let base = url.trim().trim_end_matches('/');
    if !base.starts_with("http://") && !base.starts_with("https://") {
        return None;
    }
    let full = format!("{base}{path}");
    tokio::time::timeout(PROBE_TIMEOUT, async {
        let resp = crate::http::no_redirect_client()
            .get(&full)
            .timeout(PROBE_TIMEOUT)
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await
            .ok()?;
        if resp.status() != reqwest::StatusCode::OK {
            return None;
        }
        let text = crate::http::read_bounded_text(resp, &full, MAX_COMFY_PROBE_BYTES, true)
            .await
            .ok()?;
        serde_json::from_str(&text).ok()
    })
    .await
    .ok()
    .flatten()
}

fn pid_alive(pid_file: &Path) -> bool {
    let Ok(text) = std::fs::read_to_string(pid_file) else {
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

/// Probe ComfyUI once (`/system_stats`, `/queue`, and optional `pid_file`).
pub async fn probe_once(config: &ComfyConfig) -> ComfyState {
    let display_url = config
        .public_url
        .clone()
        .unwrap_or_else(|| config.url.clone());
    let checked_at = now_millis();

    let Some(stats) = http_get_json(&config.url, "/system_stats").await else {
        let starting = config.pid_file.as_deref().is_some_and(pid_alive);
        return ComfyState {
            state: if starting { "starting" } else { "stopped" },
            url: display_url,
            version: None,
            running: 0,
            pending: 0,
            busy: false,
            ram_total: None,
            ram_free: None,
            vram_total: None,
            vram_free: None,
            torch_vram_total: None,
            torch_vram_free: None,
            checked_at,
        };
    };

    let queue = http_get_json(&config.url, "/queue").await;
    let running = queue
        .as_ref()
        .and_then(|q| q.get("queue_running"))
        .and_then(Value::as_array)
        .map_or(0, |a| a.len() as u64);
    let pending = queue
        .as_ref()
        .and_then(|q| q.get("queue_pending"))
        .and_then(Value::as_array)
        .map_or(0, |a| a.len() as u64);

    let system = stats.get("system");
    let device = stats
        .get("devices")
        .and_then(Value::as_array)
        .and_then(|a| a.first());

    ComfyState {
        state: "ready",
        url: display_url,
        version: system
            .and_then(|s| s.get("comfyui_version"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        running,
        pending,
        busy: running + pending > 0,
        ram_total: system
            .and_then(|s| s.get("ram_total"))
            .and_then(Value::as_u64),
        ram_free: system
            .and_then(|s| s.get("ram_free"))
            .and_then(Value::as_u64),
        vram_total: device
            .and_then(|d| d.get("vram_total"))
            .and_then(Value::as_u64),
        vram_free: device
            .and_then(|d| d.get("vram_free"))
            .and_then(Value::as_u64),
        torch_vram_total: device
            .and_then(|d| d.get("torch_vram_total"))
            .and_then(Value::as_u64),
        torch_vram_free: device
            .and_then(|d| d.get("torch_vram_free"))
            .and_then(Value::as_u64),
        checked_at,
    }
}

/// Background poller updating `Store` with ComfyUI's state every two seconds.
pub async fn supervise(config: ComfyConfig, store: Arc<Store>) {
    loop {
        let state = probe_once(&config).await;
        store.set_comfy(state);
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn probes_ready_and_stopped_states_with_pid_file() {
        let app = axum::Router::new()
            .route(
                "/system_stats",
                axum::routing::get(|| async {
                    r#"{"system":{"comfyui_version":"0.3.21","ram_total":130000000000,"ram_free":12000000000},"devices":[{"vram_total":130000000000,"vram_free":10000000000,"torch_vram_total":4000000000,"torch_vram_free":1000000000}]}"#
                }),
            )
            .route(
                "/queue",
                axum::routing::get(|| async { r#"{"queue_running":[["a"]],"queue_pending":[["b"],["c"]]}"# }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = ComfyConfig {
            url: format!("http://{addr}"),
            public_url: Some("http://192.0.2.11:7676".into()),
            ..ComfyConfig::default()
        };
        let state = probe_once(&cfg).await;
        assert_eq!(state.state, "ready");
        assert_eq!(state.url, "http://192.0.2.11:7676");
        assert_eq!(state.version.as_deref(), Some("0.3.21"));
        assert_eq!(state.running, 1);
        assert_eq!(state.pending, 2);
        assert!(state.busy);
        assert_eq!(state.torch_vram_total, Some(4_000_000_000));
        server.abort();

        // With no server answering and our own live PID in pid_file -> `starting`.
        let dir = std::env::temp_dir().join(format!("chaldea-comfy-pid-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let pid_path = dir.join("comfyui.pid");
        std::fs::write(&pid_path, format!("{}\n", std::process::id())).unwrap();
        let cfg_starting = ComfyConfig {
            url: "http://127.0.0.1:1".into(),
            pid_file: Some(pid_path.clone()),
            ..ComfyConfig::default()
        };
        assert_eq!(probe_once(&cfg_starting).await.state, "starting");
        let _ = std::fs::remove_file(&pid_path);
        assert_eq!(probe_once(&cfg_starting).await.state, "stopped");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
