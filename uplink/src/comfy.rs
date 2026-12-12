//! ComfyUI HTTP state poller (`/system_stats`, `/queue`, and optional pid file).
//!
//! Runs only when `[comfy]` is configured in `uplink.toml`. Uplink drives the operator's `comfy`
//! script for start/stop and delegates live HTTP probing to [`crate::services::probe_once`] so
//! `ComfyState` and `ServiceStatus` can never drift.

use std::collections::HashMap;

use serde::Serialize;

use crate::config::ComfyConfig;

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

/// Probe ComfyUI once (`/system_stats`, `/queue`, and optional `pid_file`).
pub async fn probe_once(config: &ComfyConfig) -> ComfyState {
    let svc = crate::services::RegisteredService {
        config: crate::services::from_legacy_comfy(config),
        source: "config",
    };
    crate::services::probe_once(&svc, &HashMap::new())
        .await
        .to_comfy_state()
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
