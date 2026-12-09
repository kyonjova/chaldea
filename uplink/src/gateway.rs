//! Outbound gateway sync hooks (`[[gateway_hook]]` in `uplink.toml`).
//!
//! Whenever the set of actively serving HyperFlare models changes (start, stop, switch,
//! external launch, or unexpected crash) — or when an operator calls `POST /api/gateway/sync` —
//! Uplink delivers a structured topology update to each enabled hook:
//!
//! - `kind = "webhook"`: sends an HTTP/HTTPS `POST` or `PUT` request (plain HTTP directly over
//!   Tokio TCP with zero extra crate dependencies; `https://` via `curl` using a `0600` temp
//!   config file so tokens and custom headers never appear in argv/`ps`).
//! - `kind = "command"`: runs an operator-configured command with `CHALDEA_EVENT`,
//!   `CHALDEA_ACTIVE_MODELS`, `CHALDEA_ADDED_MODELS`, `CHALDEA_REMOVED_MODELS`, and
//!   `CHALDEA_MODELS_JSON` in its environment.

use std::collections::{BTreeMap, BTreeSet};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;

use crate::api::App;
use crate::config::{GatewayHookConfig, GatewayHookKind, GatewayHookPayload};
use crate::metrics::ActiveModelEndpoint;
use crate::prom::{format_host_header, parse_http_url};

const WATCH_POLL: Duration = Duration::from_millis(500);
const DEBOUNCE: Duration = Duration::from_millis(500);
const MAX_RESPONSE_BYTES: u64 = 64 * 1024;
const MAX_ERROR_SNIPPET: usize = 240;

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn sanitize_header(s: &str) -> String {
    s.chars().filter(|&c| c != '\r' && c != '\n').collect()
}

fn sanitize_method(raw: &str) -> Result<&'static str, String> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "" | "POST" => Ok("POST"),
        "PUT" => Ok("PUT"),
        other => Err(format!(
            "unsupported webhook HTTP method '{other}' (use POST or PUT)"
        )),
    }
}

fn split_http_url(url: &str) -> Option<(String, u16, String)> {
    let rest = url.trim().strip_prefix("http://")?;
    let (authority, path) = match rest.split_once('/') {
        Some((a, p)) => (a, format!("/{p}")),
        None => (rest, "/".to_owned()),
    };
    let (host, port) = parse_http_url(&format!("http://{authority}"))?;
    Some((host, port, path))
}

fn resolve_token(hook: &GatewayHookConfig) -> Option<String> {
    if let Some(tok) = hook
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(tok.to_owned());
    }
    let var = hook
        .token_env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    std::env::var(var)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

fn effective_hook_name(hook: &GatewayHookConfig, idx: usize) -> String {
    let trimmed = hook.name.trim();
    if trimmed.is_empty() {
        format!("hook-{}", idx + 1)
    } else {
        trimmed.to_owned()
    }
}

fn unique_sorted_models(active: &[ActiveModelEndpoint]) -> Vec<String> {
    let set: BTreeSet<&str> = active.iter().map(|e| e.model.as_str()).collect();
    set.into_iter().map(str::to_owned).collect()
}

fn hook_timeout(hook: &GatewayHookConfig) -> Duration {
    Duration::from_secs(hook.timeout_seconds.clamp(1, 60))
}

#[derive(Clone, Debug, Serialize)]
pub struct HookDelivery {
    pub name: String,
    pub kind: &'static str,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
    pub latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
struct HookRecord {
    last_event: Option<String>,
    last_run_at: Option<u64>,
    last_ok: Option<bool>,
    last_status_code: Option<u16>,
    last_latency_ms: Option<u64>,
    last_error: Option<String>,
    deliveries: u64,
    failures: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct SyncReport {
    pub event: String,
    pub at: u64,
    pub active_models: Vec<String>,
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub results: Vec<HookDelivery>,
}

#[derive(Default)]
struct GatewayInner {
    records: BTreeMap<String, HookRecord>,
    last_sync_at: Option<u64>,
    last_event: Option<String>,
}

/// Shared runtime state for outbound gateway sync hooks (`GET /api/gateway`).
#[derive(Default)]
pub struct GatewayState {
    inner: Mutex<GatewayInner>,
}

impl GatewayState {
    fn record_delivery(&self, event: &str, at: u64, delivery: &HookDelivery) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.last_sync_at = Some(at);
        inner.last_event = Some(event.to_owned());
        let rec = inner.records.entry(delivery.name.clone()).or_default();
        rec.last_event = Some(event.to_owned());
        rec.last_run_at = Some(at);
        rec.last_ok = Some(delivery.ok);
        rec.last_status_code = delivery.status_code;
        rec.last_latency_ms = Some(delivery.latency_ms);
        rec.last_error = delivery.error.clone();
        rec.deliveries += 1;
        if !delivery.ok {
            rec.failures += 1;
        }
    }

    pub fn snapshot(
        &self,
        hooks: &[GatewayHookConfig],
        active: &[ActiveModelEndpoint],
    ) -> Value {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let hook_rows: Vec<Value> = hooks
            .iter()
            .enumerate()
            .map(|(idx, hook)| {
                let name = effective_hook_name(hook, idx);
                let rec = inner.records.get(&name);
                json!({
                    "name": name,
                    "enabled": hook.enabled,
                    "kind": hook.kind.as_str(),
                    "url": hook.url,
                    "method": hook.method,
                    "payload": hook.payload.as_str(),
                    "has_token": hook.token.is_some() || hook.token_env.is_some(),
                    "timeout_seconds": hook.timeout_seconds,
                    "last_event": rec.and_then(|r| r.last_event.as_ref()),
                    "last_run_at": rec.and_then(|r| r.last_run_at),
                    "last_ok": rec.and_then(|r| r.last_ok),
                    "last_status_code": rec.and_then(|r| r.last_status_code),
                    "last_latency_ms": rec.and_then(|r| r.last_latency_ms),
                    "last_error": rec.and_then(|r| r.last_error.as_ref()),
                    "deliveries": rec.map_or(0, |r| r.deliveries),
                    "failures": rec.map_or(0, |r| r.failures),
                })
            })
            .collect();
        json!({
            "active_models": unique_sorted_models(active),
            "active_endpoints": active,
            "last_sync_at": inner.last_sync_at,
            "last_event": inner.last_event,
            "hooks": hook_rows,
        })
    }
}

/// Build the JSON payload shared by `payload = "chaldea"` webhooks and `CHALDEA_MODELS_JSON`.
pub fn build_payload(
    event: &str,
    at: u64,
    added: &[String],
    removed: &[String],
    active: &[ActiveModelEndpoint],
) -> Value {
    json!({
        "event": event,
        "at": at,
        "active_models": unique_sorted_models(active),
        "added": added,
        "removed": removed,
        "active": active,
    })
}

/// Deliver one sync event to all enabled hooks (or a single named hook when `filter_name` is set).
pub async fn fire_hooks(
    state: &GatewayState,
    hooks: &[GatewayHookConfig],
    filter_name: Option<&str>,
    event: &str,
    added: Vec<String>,
    removed: Vec<String>,
    active: Vec<ActiveModelEndpoint>,
) -> SyncReport {
    let at = now_millis();
    let active_models = unique_sorted_models(&active);
    let payload_val = build_payload(event, at, &added, &removed, &active);
    let payload_json = payload_val.to_string();

    let mut handles = Vec::new();
    for (idx, hook) in hooks.iter().enumerate() {
        let name = effective_hook_name(hook, idx);
        if let Some(target) = filter_name {
            if name != target {
                continue;
            }
        } else if !hook.enabled {
            continue;
        }
        let hook_cloned = hook.clone();
        let event_s = event.to_owned();
        let active_s = active_models.join(",");
        let added_s = added.join(",");
        let removed_s = removed.join(",");
        let json_s = payload_json.clone();
        handles.push(tokio::spawn(async move {
            deliver_one(
                &name,
                &hook_cloned,
                &event_s,
                &active_s,
                &added_s,
                &removed_s,
                &json_s,
            )
            .await
        }));
    }

    let mut results = Vec::with_capacity(handles.len());
    for handle in handles {
        if let Ok(delivery) = handle.await {
            if !delivery.ok
                && let Some(err) = &delivery.error
            {
                eprintln!(
                    "uplink: gateway hook '{}' ({}) failed: {err}",
                    delivery.name, delivery.kind
                );
            }
            state.record_delivery(event, at, &delivery);
            results.push(delivery);
        }
    }

    SyncReport {
        event: event.to_owned(),
        at,
        active_models,
        added,
        removed,
        results,
    }
}

async fn deliver_one(
    name: &str,
    hook: &GatewayHookConfig,
    event: &str,
    active_csv: &str,
    added_csv: &str,
    removed_csv: &str,
    payload_json: &str,
) -> HookDelivery {
    let started = Instant::now();
    let timeout = hook_timeout(hook);
    match hook.kind {
        GatewayHookKind::Webhook => {
            let body = match hook.payload {
                GatewayHookPayload::Chaldea => payload_json,
                GatewayHookPayload::Empty => "",
            };
            match deliver_webhook(hook, body, timeout).await {
                Ok(code) => HookDelivery {
                    name: name.to_owned(),
                    kind: hook.kind.as_str(),
                    ok: true,
                    status_code: Some(code),
                    latency_ms: started.elapsed().as_millis() as u64,
                    error: None,
                },
                Err((code, err)) => HookDelivery {
                    name: name.to_owned(),
                    kind: hook.kind.as_str(),
                    ok: false,
                    status_code: code,
                    latency_ms: started.elapsed().as_millis() as u64,
                    error: Some(err),
                },
            }
        }
        GatewayHookKind::Command => {
            match deliver_command(
                hook,
                event,
                active_csv,
                added_csv,
                removed_csv,
                payload_json,
                timeout,
            )
            .await
            {
                Ok(()) => HookDelivery {
                    name: name.to_owned(),
                    kind: hook.kind.as_str(),
                    ok: true,
                    status_code: None,
                    latency_ms: started.elapsed().as_millis() as u64,
                    error: None,
                },
                Err(err) => HookDelivery {
                    name: name.to_owned(),
                    kind: hook.kind.as_str(),
                    ok: false,
                    status_code: None,
                    latency_ms: started.elapsed().as_millis() as u64,
                    error: Some(err),
                },
            }
        }
    }
}

async fn deliver_webhook(
    hook: &GatewayHookConfig,
    body: &str,
    timeout: Duration,
) -> Result<u16, (Option<u16>, String)> {
    let url = hook
        .url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| (None, "webhook hook is missing 'url'".to_owned()))?;
    let method = sanitize_method(&hook.method).map_err(|e| (None, e))?;
    let token = resolve_token(hook);

    if url.starts_with("http://") {
        send_http_webhook(url, method, token.as_deref(), &hook.headers, body, timeout).await
    } else if url.starts_with("https://") {
        send_curl_webhook(url, method, token.as_deref(), &hook.headers, body, timeout).await
    } else {
        Err((None, format!("unsupported webhook URL scheme: {url}")))
    }
}

async fn send_http_webhook(
    url: &str,
    method: &str,
    token: Option<&str>,
    headers: &BTreeMap<String, String>,
    body: &str,
    timeout: Duration,
) -> Result<u16, (Option<u16>, String)> {
    let (host, port, path) =
        split_http_url(url).ok_or_else(|| (None, format!("invalid webhook url: {url}")))?;
    tokio::time::timeout(timeout, async {
        let host_hdr = format_host_header(&host, port);
        let mut stream = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(|e| (None, format!("cannot connect to {host_hdr}: {e}")))?;

        let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {host_hdr}\r\n");
        let mut has_ct = false;
        let mut has_auth = false;
        for (k, v) in headers {
            let k_clean = sanitize_header(k);
            let k_trim = k_clean.trim();
            if k_trim.is_empty() || k_trim.contains(':') {
                continue;
            }
            if k_trim.eq_ignore_ascii_case("host")
                || k_trim.eq_ignore_ascii_case("content-length")
                || k_trim.eq_ignore_ascii_case("connection")
            {
                continue;
            }
            if k_trim.eq_ignore_ascii_case("content-type") {
                has_ct = true;
            }
            if k_trim.eq_ignore_ascii_case("authorization") {
                has_auth = true;
            }
            req.push_str(&format!("{k_trim}: {}\r\n", sanitize_header(v)));
        }
        if !body.is_empty() && !has_ct {
            req.push_str("Content-Type: application/json\r\n");
        }
        if !has_auth
            && let Some(tok) = token
        {
            req.push_str(&format!("Authorization: Bearer {}\r\n", sanitize_header(tok)));
        }
        req.push_str(&format!(
            "Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        ));

        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| (None, format!("write error: {e}")))?;
        if !body.is_empty() {
            stream
                .write_all(body.as_bytes())
                .await
                .map_err(|e| (None, format!("write error: {e}")))?;
        }

        let mut resp = Vec::new();
        stream
            .take(MAX_RESPONSE_BYTES)
            .read_to_end(&mut resp)
            .await
            .map_err(|e| (None, format!("read error: {e}")))?;
        let text = String::from_utf8_lossy(&resp);
        let status = text
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .unwrap_or(0);
        if (200..300).contains(&status) {
            Ok(status)
        } else {
            let body_snippet = text
                .split_once("\r\n\r\n")
                .map(|(_, b)| b.trim())
                .unwrap_or("")
                .chars()
                .take(MAX_ERROR_SNIPPET)
                .collect::<String>();
            let detail = if body_snippet.is_empty() {
                format!("webhook returned HTTP {status}")
            } else {
                format!("webhook returned HTTP {status}: {body_snippet}")
            };
            Err((Some(status).filter(|&s| s > 0), detail))
        }
    })
    .await
    .map_err(|_| (None, format!("webhook timed out after {}s", timeout.as_secs())))?
}

struct TempFileGuard(std::path::PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn write_curl_headers_config(
    token: Option<&str>,
    headers: &BTreeMap<String, String>,
    has_body: bool,
) -> Result<TempFileGuard, String> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let mut nonce = [0u8; 8];
    getrandom::fill(&mut nonce).map_err(|e| format!("cannot generate nonce: {e}"))?;
    let hex: String = nonce.iter().map(|b| format!("{b:02x}")).collect();
    let path = std::env::temp_dir().join(format!(
        "chaldea-gwhook-{}-{hex}.cfg",
        std::process::id()
    ));
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(|e| format!("cannot create curl header config: {e}"))?;

    let escape = |s: &str| {
        sanitize_header(s)
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
    };

    let mut has_ct = false;
    let mut has_auth = false;
    for (k, v) in headers {
        let k_clean = sanitize_header(k);
        let k_trim = k_clean.trim();
        if k_trim.is_empty() || k_trim.contains(':') {
            continue;
        }
        if k_trim.eq_ignore_ascii_case("content-type") {
            has_ct = true;
        }
        if k_trim.eq_ignore_ascii_case("authorization") {
            has_auth = true;
        }
        writeln!(f, "header = \"{}: {}\"", escape(k_trim), escape(v))
            .map_err(|e| format!("cannot write curl header config: {e}"))?;
    }
    if has_body && !has_ct {
        writeln!(f, "header = \"Content-Type: application/json\"")
            .map_err(|e| format!("cannot write curl header config: {e}"))?;
    }
    if !has_auth
        && let Some(tok) = token
    {
        writeln!(f, "header = \"Authorization: Bearer {}\"", escape(tok))
            .map_err(|e| format!("cannot write curl header config: {e}"))?;
    }
    Ok(TempFileGuard(path))
}

async fn send_curl_webhook(
    url: &str,
    method: &str,
    token: Option<&str>,
    headers: &BTreeMap<String, String>,
    body: &str,
    timeout: Duration,
) -> Result<u16, (Option<u16>, String)> {
    let guard = write_curl_headers_config(token, headers, !body.is_empty())
        .map_err(|e| (None, e))?;
    let mut cmd = Command::new("curl");
    cmd.args([
        "-sS",
        "--max-time",
        &timeout.as_secs().to_string(),
        "-X",
        method,
        "-w",
        "\n%{http_code}",
        "-K",
    ])
    .arg(&guard.0);
    if !body.is_empty() {
        cmd.args(["--data-binary", "@-"]);
    }
    cmd.arg("--")
        .arg(url)
        .stdin(if body.is_empty() {
            Stdio::null()
        } else {
            Stdio::piped()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .map_err(|e| (None, format!("cannot run curl for https webhook: {e}")))?;
    let body_bytes = body.as_bytes().to_vec();
    let out = tokio::time::timeout(timeout + Duration::from_secs(2), async {
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(&body_bytes).await;
            drop(stdin);
        }
        child.wait_with_output().await
    })
    .await
    .map_err(|_| (None, format!("https webhook timed out after {}s", timeout.as_secs())))?
    .map_err(|e| (None, format!("curl error: {e}")))?;

    let stdout = String::from_utf8_lossy(&out.stdout);
    let (resp_body, code_str) = stdout.rsplit_once('\n').unwrap_or(("", stdout.trim()));
    let status = code_str.trim().parse::<u16>().ok().filter(|&s| s > 0);
    if out.status.success()
        && let Some(code) = status
        && (200..300).contains(&code)
    {
        return Ok(code);
    }
    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
    let snippet: String = if !stderr.is_empty() {
        stderr
    } else {
        resp_body.trim().to_owned()
    }
    .chars()
    .take(MAX_ERROR_SNIPPET)
    .collect();
    let msg = match (status, snippet.is_empty()) {
        (Some(code), true) => format!("webhook returned HTTP {code}"),
        (Some(code), false) => format!("webhook returned HTTP {code}: {snippet}"),
        (None, true) => format!("curl failed ({})", out.status),
        (None, false) => format!("curl failed: {snippet}"),
    };
    Err((status, msg))
}

async fn deliver_command(
    hook: &GatewayHookConfig,
    event: &str,
    active_csv: &str,
    added_csv: &str,
    removed_csv: &str,
    payload_json: &str,
    timeout: Duration,
) -> Result<(), String> {
    let Some((prog, args)) = hook.command.split_first() else {
        return Err("command hook has empty 'command' array".to_owned());
    };
    let mut cmd = Command::new(prog);
    cmd.args(args)
        .env("CHALDEA_EVENT", event)
        .env("CHALDEA_ACTIVE_MODELS", active_csv)
        .env("CHALDEA_ADDED_MODELS", added_csv)
        .env("CHALDEA_REMOVED_MODELS", removed_csv)
        .env("CHALDEA_MODELS_JSON", payload_json)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let child = cmd
        .spawn()
        .map_err(|e| format!("cannot start command '{prog}': {e}"))?;
    let out = tokio::time::timeout(timeout, child.wait_with_output())
        .await
        .map_err(|_| format!("command timed out after {}s", timeout.as_secs()))?
        .map_err(|e| format!("command error: {e}"))?;
    if out.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        let detail: String = if !stderr.is_empty() { stderr } else { stdout }
            .chars()
            .take(MAX_ERROR_SNIPPET)
            .collect();
        if detail.is_empty() {
            Err(format!("command exited with {}", out.status))
        } else {
            Err(format!("command exited with {}: {detail}", out.status))
        }
    }
}

type EndpointSig = BTreeSet<(String, String, String, Option<String>)>;

fn signature_of(endpoints: &[ActiveModelEndpoint]) -> EndpointSig {
    endpoints
        .iter()
        .map(|e| (e.group.clone(), e.launch.clone(), e.model.clone(), e.url.clone()))
        .collect()
}

fn diff_models(prev: &[ActiveModelEndpoint], next: &[ActiveModelEndpoint]) -> (Vec<String>, Vec<String>) {
    let prev_set: BTreeSet<&str> = prev.iter().map(|e| e.model.as_str()).collect();
    let next_set: BTreeSet<&str> = next.iter().map(|e| e.model.as_str()).collect();
    let added = next_set
        .difference(&prev_set)
        .map(|s| (*s).to_owned())
        .collect();
    let removed = prev_set
        .difference(&next_set)
        .map(|s| (*s).to_owned())
        .collect();
    (added, removed)
}

/// Spawn a lightweight background watcher that fires enabled `[[gateway_hook]]` entries
/// whenever the cluster's serving model topology changes. Returns `None` when no enabled
/// hooks are configured (zero runtime overhead).
pub fn spawn_watcher(app: Arc<App>) -> Option<tokio::task::JoinHandle<()>> {
    if !app.config.gateway_hooks.iter().any(|h| h.enabled) {
        return None;
    }
    Some(tokio::spawn(async move {
        // Wait until the metrics stream has delivered an initial sample so we capture the
        // baseline serving models instead of firing a spurious change on startup.
        while !app.store.has_samples() {
            tokio::time::sleep(WATCH_POLL).await;
        }
        // Give `prom::supervise` one tick to populate model IDs from `/v1/models` on startup.
        tokio::time::sleep(Duration::from_secs(1)).await;

        let mut last_endpoints = app.store.active_model_endpoints();
        let mut last_sig = signature_of(&last_endpoints);

        loop {
            tokio::time::sleep(WATCH_POLL).await;
            let current = app.store.active_model_endpoints();
            let sig = signature_of(&current);
            if sig == last_sig {
                continue;
            }

            // Short debounce so rapid state transitions settle into one clean notification.
            tokio::time::sleep(DEBOUNCE).await;
            let settled = app.store.active_model_endpoints();
            let settled_sig = signature_of(&settled);
            if settled_sig == last_sig {
                continue;
            }

            let (added, removed) = diff_models(&last_endpoints, &settled);
            last_endpoints = settled.clone();
            last_sig = settled_sig;

            let report = fire_hooks(
                &app.gateway,
                &app.config.gateway_hooks,
                None,
                "models_changed",
                added,
                removed,
                settled,
            )
            .await;

            let ok_count = report.results.iter().filter(|r| r.ok).count();
            let fail_count = report.results.len().saturating_sub(ok_count);
            app.record_audit(
                "gateway",
                json!({
                    "action": "models_changed",
                    "active_models": report.active_models,
                    "added": report.added,
                    "removed": report.removed,
                    "ok_count": ok_count,
                    "fail_count": fail_count,
                }),
            )
            .await;
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_endpoint(group: &str, model: &str, url: &str) -> ActiveModelEndpoint {
        ActiveModelEndpoint {
            group: group.to_owned(),
            launch: format!("{group}-20261208-abcd"),
            model: model.to_owned(),
            url: Some(url.to_owned()),
            rank0_node: Some("spark-0".to_owned()),
            max_model_len: Some(131_072),
            active_requests: 0,
            pending_requests: 0,
        }
    }

    #[tokio::test]
    async fn fires_http_webhook_with_chaldea_payload_headers_and_bearer_token() {
        let captured = Arc::new(Mutex::new(None::<(String, String, String, Value)>));
        let cap = captured.clone();
        let app = axum::Router::new().route(
            "/sync",
            axum::routing::post(move |headers: axum::http::HeaderMap, body: String| {
                let cap = cap.clone();
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    let custom = headers
                        .get("x-gateway")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    let ct = headers
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    let json_body: Value = serde_json::from_str(&body).unwrap();
                    *cap.lock().unwrap() = Some((auth, custom, ct, json_body));
                    "ok"
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut headers = BTreeMap::new();
        headers.insert("X-Gateway".into(), "dsh-sync".into());
        let hooks = vec![GatewayHookConfig {
            name: "dsh".into(),
            enabled: true,
            kind: GatewayHookKind::Webhook,
            url: Some(format!("http://{addr}/sync")),
            method: "POST".into(),
            payload: GatewayHookPayload::Chaldea,
            token: Some("gw_secret".into()),
            headers,
            ..GatewayHookConfig::default()
        }];
        let state = GatewayState::default();
        let active = vec![sample_endpoint(
            "dsv4f",
            "Deepseek-V4.1-Flash-1017",
            "http://192.0.2.10:7777",
        )];

        let report = fire_hooks(
            &state,
            &hooks,
            None,
            "models_changed",
            vec!["Deepseek-V4.1-Flash-1017".into()],
            vec!["GLM-5.3-Flash".into()],
            active.clone(),
        )
        .await;

        assert_eq!(report.results.len(), 1);
        assert!(report.results[0].ok);
        assert_eq!(report.results[0].status_code, Some(200));

        let (auth, custom, ct, body) = captured.lock().unwrap().clone().unwrap();
        assert_eq!(auth, "Bearer gw_secret");
        assert_eq!(custom, "dsh-sync");
        assert_eq!(ct, "application/json");
        assert_eq!(body["event"], "models_changed");
        assert_eq!(body["added"], json!(["Deepseek-V4.1-Flash-1017"]));
        assert_eq!(body["removed"], json!(["GLM-5.3-Flash"]));
        assert_eq!(body["active"][0]["group"], "dsv4f");
        assert_eq!(body["active"][0]["url"], "http://192.0.2.10:7777");

        let snap = state.snapshot(&hooks, &active);
        assert_eq!(snap["hooks"][0]["deliveries"], 1);
        assert_eq!(snap["hooks"][0]["failures"], 0);
        assert_eq!(snap["hooks"][0]["last_ok"], true);
        server.abort();
    }

    #[tokio::test]
    async fn empty_payload_put_webhook_and_non_2xx_failure_tracking() {
        let captured = Arc::new(Mutex::new(None::<String>));
        let cap = captured.clone();
        let app = axum::Router::new()
            .route(
                "/refresh",
                axum::routing::put(move |body: String| {
                    let cap = cap.clone();
                    async move {
                        *cap.lock().unwrap() = Some(body);
                        axum::http::StatusCode::NO_CONTENT
                    }
                }),
            )
            .route(
                "/fail",
                axum::routing::post(|| async {
                    (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "upstream down")
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let hooks = vec![
            GatewayHookConfig {
                name: "bifrost".into(),
                enabled: true,
                kind: GatewayHookKind::Webhook,
                url: Some(format!("http://{addr}/refresh")),
                method: "PUT".into(),
                payload: GatewayHookPayload::Empty,
                ..GatewayHookConfig::default()
            },
            GatewayHookConfig {
                name: "broken".into(),
                enabled: true,
                kind: GatewayHookKind::Webhook,
                url: Some(format!("http://{addr}/fail")),
                ..GatewayHookConfig::default()
            },
            GatewayHookConfig {
                name: "disabled-hook".into(),
                enabled: false,
                kind: GatewayHookKind::Webhook,
                url: Some(format!("http://{addr}/fail")),
                ..GatewayHookConfig::default()
            },
        ];
        let state = GatewayState::default();
        let report = fire_hooks(&state, &hooks, None, "manual_sync", vec![], vec![], vec![]).await;

        assert_eq!(report.results.len(), 2);
        let ok_res = report.results.iter().find(|r| r.name == "bifrost").unwrap();
        assert!(ok_res.ok);
        assert_eq!(ok_res.status_code, Some(204));
        assert_eq!(captured.lock().unwrap().as_deref(), Some(""));

        let bad_res = report.results.iter().find(|r| r.name == "broken").unwrap();
        assert!(!bad_res.ok);
        assert_eq!(bad_res.status_code, Some(500));
        assert!(
            bad_res
                .error
                .as_deref()
                .unwrap_or("")
                .contains("upstream down")
        );
        server.abort();
    }

    #[tokio::test]
    async fn command_hook_receives_chaldea_env_vars() {
        let out_file = std::env::temp_dir().join(format!(
            "chaldea-gwhook-cmd-{}.txt",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&out_file);
        let hooks = vec![GatewayHookConfig {
            name: "local-script".into(),
            enabled: true,
            kind: GatewayHookKind::Command,
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "printf '%s|%s|%s' \"$CHALDEA_EVENT\" \"$CHALDEA_ACTIVE_MODELS\" \"$CHALDEA_MODELS_JSON\" > {}",
                    out_file.display()
                ),
            ],
            ..GatewayHookConfig::default()
        }];
        let state = GatewayState::default();
        let active = vec![sample_endpoint("glm53f", "GLM-5.3-Flash", "http://192.0.2.12:7777")];
        let report = fire_hooks(
            &state,
            &hooks,
            None,
            "models_changed",
            vec!["GLM-5.3-Flash".into()],
            vec![],
            active,
        )
        .await;

        assert_eq!(report.results.len(), 1);
        assert!(report.results[0].ok);
        let written = std::fs::read_to_string(&out_file).unwrap();
        let _ = std::fs::remove_file(&out_file);
        let parts: Vec<&str> = written.splitn(3, '|').collect();
        assert_eq!(parts[0], "models_changed");
        assert_eq!(parts[1], "GLM-5.3-Flash");
        let parsed: Value = serde_json::from_str(parts[2]).unwrap();
        assert_eq!(parsed["active_models"], json!(["GLM-5.3-Flash"]));
    }
}
