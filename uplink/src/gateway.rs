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
const SLIDING_DEBOUNCE: Duration = Duration::from_millis(1500);
const ENRICH_GRACE: Duration = Duration::from_millis(2500);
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
    let without_frag = rest.split_once('#').map_or(rest, |(before, _)| before);
    let (authority, path) = match without_frag.find(['/', '?']) {
        Some(idx) if without_frag.as_bytes()[idx] == b'/' => {
            (&without_frag[..idx], without_frag[idx..].to_owned())
        }
        Some(idx) => (&without_frag[..idx], format!("/{}", &without_frag[idx..])),
        None => (without_frag, "/".to_owned()),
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

fn raw_hook_name(hook: &GatewayHookConfig, idx: usize) -> String {
    let trimmed = hook.name.trim();
    if trimmed.is_empty() {
        format!("hook-{}", idx + 1)
    } else {
        trimmed.to_owned()
    }
}

/// Compute deterministic, guaranteed collision-free names for configured `[[gateway_hook]]` entries.
pub fn effective_hook_names(hooks: &[GatewayHookConfig]) -> Vec<String> {
    let mut used: BTreeSet<String> = BTreeSet::new();
    hooks
        .iter()
        .enumerate()
        .map(|(idx, hook)| {
            let base = raw_hook_name(hook, idx);
            let mut candidate = base.clone();
            let mut suffix = 1usize;
            while !used.insert(candidate.clone()) {
                suffix += 1;
                candidate = format!("{base}#{suffix}");
            }
            candidate
        })
        .collect()
}

/// Validate `[[gateway_hook]]` entries at startup and return human-readable warnings for any
/// misconfiguration (duplicate names, reserved `#` in names, missing URL/command, both `token`
/// and `token_env` set, unsupported scheme or HTTP method).
pub fn validate_hooks(hooks: &[GatewayHookConfig]) -> Vec<String> {
    let mut warnings = Vec::new();
    let mut seen = BTreeSet::new();
    for (idx, hook) in hooks.iter().enumerate() {
        let base = raw_hook_name(hook, idx);
        if base.contains('#') {
            warnings.push(format!(
                "gateway hook name '{base}' contains '#' (reserved for duplicate disambiguation)"
            ));
        }
        if !seen.insert(base.clone()) {
            warnings.push(format!(
                "duplicate [[gateway_hook]] name '{base}' (disambiguated at runtime)"
            ));
        }
        if !hook.enabled {
            continue;
        }
        match hook.kind {
            GatewayHookKind::Webhook => {
                match hook.url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    None => {
                        warnings.push(format!("gateway hook '{base}' (webhook) is missing 'url'"))
                    }
                    Some(u) if !u.starts_with("http://") && !u.starts_with("https://") => {
                        warnings.push(format!(
                            "gateway hook '{base}' has unsupported webhook URL scheme '{u}'"
                        ));
                    }
                    Some(u) if u.starts_with("http://") && split_http_url(u).is_none() => {
                        warnings.push(format!(
                            "gateway hook '{base}' has invalid webhook URL '{u}'"
                        ));
                    }
                    Some(_) => {}
                }
                if let Err(err) = sanitize_method(&hook.method) {
                    warnings.push(format!("gateway hook '{base}': {err}"));
                }
                if hook.token.as_deref().is_some_and(|t| !t.trim().is_empty())
                    && hook
                        .token_env
                        .as_deref()
                        .is_some_and(|t| !t.trim().is_empty())
                {
                    warnings.push(format!(
                        "gateway hook '{base}' sets both 'token' and 'token_env' ('token' takes precedence)"
                    ));
                }
            }
            GatewayHookKind::Command => {
                if hook.command.is_empty() {
                    warnings.push(format!(
                        "gateway hook '{base}' (command) has empty 'command' array"
                    ));
                }
            }
        }
    }
    warnings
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
    /// Per-hook delivery mutexes so manual and automatic syncs serialize in order per hook
    /// without blocking unrelated fast hooks behind a slow or timing-out hook.
    hook_locks: Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl GatewayState {
    fn lock_for(&self, hook_name: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.hook_locks.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(hook_name.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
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

    pub fn snapshot(&self, hooks: &[GatewayHookConfig], active: &[ActiveModelEndpoint]) -> Value {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let names = effective_hook_names(hooks);
        let hook_rows: Vec<Value> = hooks
            .iter()
            .zip(names)
            .map(|(hook, name)| {
                let rec = inner.records.get(&name);
                json!({
                    "name": name,
                    "enabled": hook.enabled,
                    "kind": hook.kind.as_str(),
                    "url": hook.url.as_deref().map(redact_secret_url),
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

    /// Snapshot `(effective_name, deliveries, failures)` for every configured gateway hook.
    pub fn hook_counters(&self, hooks: &[GatewayHookConfig]) -> Vec<(String, u64, u64)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        effective_hook_names(hooks)
            .into_iter()
            .map(|name| {
                let rec = inner.records.get(&name);
                (
                    name,
                    rec.map_or(0, |r| r.deliveries),
                    rec.map_or(0, |r| r.failures),
                )
            })
            .collect()
    }
}

/// Redact userinfo and secret path/query tokens from outbound notification/webhook URLs
/// (e.g., hosted `ntfy.sh/<topic>` or Slack/Discord webhook URLs), keeping scheme + host[:port].
pub fn redact_secret_url(url: &str) -> String {
    let trimmed = url.trim();
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return "<redacted>".to_owned();
    };
    let (authority, tail) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    if tail.is_empty() || tail == "/" {
        format!("{scheme}://{host_port}")
    } else {
        format!("{scheme}://{host_port}/<redacted>")
    }
}

/// Build the JSON payload shared by `payload = "chaldea"` webhooks and `CHALDEA_MODELS_JSON`.
pub fn build_payload(
    event: &str,
    at: u64,
    added: &[String],
    removed: &[String],
    active: &[ActiveModelEndpoint],
    openai_url: Option<&str>,
) -> Value {
    let mut obj = json!({
        "event": event,
        "at": at,
        "active_models": unique_sorted_models(active),
        "added": added,
        "removed": removed,
        "active": active,
    });
    if let Some(url) = openai_url.map(str::trim).filter(|s| !s.is_empty()) {
        obj["openai_url"] = json!(url);
    }
    obj
}

/// Deliver one sync event to all enabled hooks (or a single named enabled hook when `filter_name` is set).
#[allow(clippy::too_many_arguments)]
pub async fn fire_hooks(
    state: &GatewayState,
    hooks: &[GatewayHookConfig],
    filter_name: Option<&str>,
    event: &str,
    added: Vec<String>,
    removed: Vec<String>,
    active: Vec<ActiveModelEndpoint>,
    openai_url: Option<&str>,
) -> SyncReport {
    let at = now_millis();
    let active_models = unique_sorted_models(&active);
    let payload_val = build_payload(event, at, &added, &removed, &active, openai_url);
    let payload_json = payload_val.to_string();

    let names = effective_hook_names(hooks);
    let mut handles = Vec::new();
    for (hook, name) in hooks.iter().zip(names) {
        if !hook.enabled {
            continue;
        }
        if let Some(target) = filter_name
            && name != target
        {
            continue;
        }
        let hook_lock = state.lock_for(&name);
        let hook_cloned = hook.clone();
        let event_s = event.to_owned();
        let active_s = active_models.join(",");
        let added_s = added.join(",");
        let removed_s = removed.join(",");
        let json_s = payload_json.clone();
        handles.push(tokio::spawn(async move {
            let _guard = hook_lock.lock().await;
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
                tracing::warn!(
                    hook = %delivery.name,
                    kind = %delivery.kind,
                    status_code = ?delivery.status_code,
                    error = %err,
                    "gateway hook failed"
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
        Err((
            None,
            format!("unsupported webhook URL scheme: {}", redact_secret_url(url)),
        ))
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
    let (host, port, path) = split_http_url(url).ok_or_else(|| {
        (
            None,
            format!("invalid webhook url: {}", redact_secret_url(url)),
        )
    })?;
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
        if !has_auth && let Some(tok) = token {
            req.push_str(&format!(
                "Authorization: Bearer {}\r\n",
                sanitize_header(tok)
            ));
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

        // Read response headers first so keep-alive servers that ignore `Connection: close`
        // do not hang until timeout after sending `200 OK` + `Content-Length: 0`.
        let mut resp = Vec::with_capacity(1024);
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            if let Some(pos) = resp.windows(4).position(|w| w == b"\r\n\r\n") {
                break Some(pos);
            }
            if resp.len() >= MAX_RESPONSE_BYTES as usize {
                break None;
            }
            match stream.read(&mut tmp).await {
                Ok(0) => break None,
                Ok(n) => {
                    let take = n.min(MAX_RESPONSE_BYTES as usize - resp.len());
                    resp.extend_from_slice(&tmp[..take]);
                }
                Err(e) => return Err((None, format!("read error: {e}"))),
            }
        };

        let head_bytes = match header_end {
            Some(pos) => &resp[..pos],
            None => &resp[..],
        };
        let head_text = String::from_utf8_lossy(head_bytes);
        let mut head_lines = head_text.lines();
        let status = head_lines
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .unwrap_or(0);
        if (200..300).contains(&status) {
            return Ok(status);
        }

        let mut content_length: Option<usize> = None;
        for line in head_lines {
            if let Some((k, v)) = line.split_once(':')
                && k.trim().eq_ignore_ascii_case("content-length")
                && let Ok(n) = v.trim().parse::<usize>()
            {
                content_length = Some(n);
            }
        }
        let body_start = header_end.map_or(resp.len(), |pos| pos + 4);
        let mut body_bytes = resp[body_start..].to_vec();
        let max_body = content_length
            .unwrap_or(MAX_RESPONSE_BYTES as usize)
            .min(MAX_RESPONSE_BYTES as usize);
        if body_bytes.len() < max_body {
            let drain_limit = Duration::from_secs(1).min(timeout);
            let _ = tokio::time::timeout(drain_limit, async {
                while body_bytes.len() < max_body {
                    match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            let take = n.min(max_body - body_bytes.len());
                            body_bytes.extend_from_slice(&tmp[..take]);
                        }
                    }
                }
            })
            .await;
        }
        let body_snippet = String::from_utf8_lossy(&body_bytes)
            .trim()
            .chars()
            .take(MAX_ERROR_SNIPPET)
            .collect::<String>();
        let detail = if body_snippet.is_empty() {
            format!("webhook returned HTTP {status}")
        } else {
            format!("webhook returned HTTP {status}: {body_snippet}")
        };
        Err((Some(status).filter(|&s| s > 0), detail))
    })
    .await
    .map_err(|_| {
        (
            None,
            format!("webhook timed out after {}s", timeout.as_secs()),
        )
    })?
}

fn write_curl_headers_config(
    token: Option<&str>,
    headers: &BTreeMap<String, String>,
    has_body: bool,
) -> Result<crate::config::PrivateTempFile, String> {
    use std::fmt::Write;

    let escape = |s: &str| {
        sanitize_header(s)
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
    };

    let mut content = String::new();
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
        let _ = writeln!(content, "header = \"{}: {}\"", escape(k_trim), escape(v));
    }
    if has_body && !has_ct {
        let _ = writeln!(content, "header = \"Content-Type: application/json\"");
    }
    if !has_auth && let Some(tok) = token {
        let _ = writeln!(
            content,
            "header = \"Authorization: Bearer {}\"",
            escape(tok)
        );
    }
    crate::config::write_private_curl_config("gwhook", &content)
}

async fn send_curl_webhook(
    url: &str,
    method: &str,
    token: Option<&str>,
    headers: &BTreeMap<String, String>,
    body: &str,
    timeout: Duration,
) -> Result<u16, (Option<u16>, String)> {
    let guard =
        write_curl_headers_config(token, headers, !body.is_empty()).map_err(|e| (None, e))?;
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
    let stdin_writer = child.stdin.take().map(|mut stdin| {
        tokio::spawn(async move {
            let _ = stdin.write_all(&body_bytes).await;
            let _ = stdin.shutdown().await;
        })
    });
    let out = tokio::time::timeout(timeout + Duration::from_secs(2), child.wait_with_output())
        .await
        .map_err(|_| {
            if let Some(handle) = &stdin_writer {
                handle.abort();
            }
            (
                None,
                format!("https webhook timed out after {}s", timeout.as_secs()),
            )
        })?
        .map_err(|e| (None, format!("curl error: {e}")))?;
    if let Some(handle) = stdin_writer {
        let _ = handle.await;
    }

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
    // Run the command in its own process group so timeout/drop kills any forked children too.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    struct ProcessGroupGuard(Option<libc::pid_t>);
    impl Drop for ProcessGroupGuard {
        fn drop(&mut self) {
            if let Some(pgid) = self.0.take() {
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
            }
        }
    }
    let child = cmd
        .spawn()
        .map_err(|e| format!("cannot start command '{prog}': {e}"))?;
    let mut pg_guard = ProcessGroupGuard(child.id().map(|p| p as libc::pid_t));
    let out = tokio::time::timeout(timeout, child.wait_with_output())
        .await
        .map_err(|_| format!("command timed out after {}s", timeout.as_secs()))?
        .map_err(|e| format!("command error: {e}"))?;
    pg_guard.0 = None;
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
        .map(|e| {
            (
                e.group.clone(),
                e.launch.clone(),
                e.model.clone(),
                e.url.clone(),
            )
        })
        .collect()
}

fn diff_models(
    prev: &[ActiveModelEndpoint],
    next: &[ActiveModelEndpoint],
) -> (Vec<String>, Vec<String>) {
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

/// Run the gateway model-change watcher loop (used by the background task supervisor).
pub async fn run_watcher(app: Arc<App>) {
    if !app.config.gateway_hooks.iter().any(|h| h.enabled) {
        return;
    }
    // Wait until the metrics stream has delivered an initial sample so we capture the
    // baseline serving models instead of firing a spurious change on startup.
    while !app.store.has_samples() {
        tokio::time::sleep(WATCH_POLL).await;
    }
    // Wait up to ENRICH_GRACE for `prom::supervise` to populate model IDs & rank-0 URLs on startup.
    let boot_deadline = Instant::now() + ENRICH_GRACE;
    loop {
        let eps = app.store.active_model_endpoints();
        if eps.iter().all(|e| e.url.is_some()) || Instant::now() >= boot_deadline {
            break;
        }
        tokio::time::sleep(WATCH_POLL).await;
    }

    let mut last_endpoints = crate::api::resolve_active_endpoints(&app).await;
    let mut last_sig = signature_of(&last_endpoints);

    loop {
        tokio::time::sleep(WATCH_POLL).await;
        let current = crate::api::resolve_active_endpoints(&app).await;
        let sig = signature_of(&current);
        if sig == last_sig {
            continue;
        }

        // Sliding debounce longer than `prom::POLL_INTERVAL` (1s) so rapid transitions and
        // Prometheus `/v1/models` enrichment settle into a single clean notification.
        let mut candidate = current;
        let mut candidate_sig = sig;
        let mut stable_since = Instant::now();
        let enrich_deadline = Instant::now() + ENRICH_GRACE;
        loop {
            tokio::time::sleep(WATCH_POLL).await;
            let next = crate::api::resolve_active_endpoints(&app).await;
            let next_sig = signature_of(&next);
            if next_sig != candidate_sig {
                candidate = next;
                candidate_sig = next_sig;
                stable_since = Instant::now();
                continue;
            }
            let missing_url = candidate.iter().any(|e| e.url.is_none());
            if stable_since.elapsed() >= SLIDING_DEBOUNCE
                && (!missing_url || Instant::now() >= enrich_deadline)
            {
                break;
            }
        }

        if candidate_sig == last_sig {
            continue;
        }

        let (added, removed) = diff_models(&last_endpoints, &candidate);
        last_endpoints = candidate.clone();
        last_sig = candidate_sig;

        let openai_url = app
            .config
            .openai
            .enabled
            .then_some(app.config.openai.public_url.as_deref())
            .flatten();
        let report = fire_hooks(
            &app.gateway,
            &app.config.gateway_hooks,
            None,
            "models_changed",
            added,
            removed,
            candidate,
            openai_url,
        )
        .await;

        let ok_count = report.results.iter().filter(|r| r.ok).count();
        let fail_count = report.results.len().saturating_sub(ok_count);
        app.record_audit(
            "gateway",
            json!({
                "event": "models_changed",
                "active_models": report.active_models,
                "added": report.added,
                "removed": report.removed,
                "ok_count": ok_count,
                "fail_count": fail_count,
            }),
        )
        .await;
    }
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
            Some("http://192.0.2.10:7979/v1"),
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
        assert_eq!(body["openai_url"], "http://192.0.2.10:7979/v1");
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
                    (
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                        "upstream down",
                    )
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
        let report = fire_hooks(
            &state,
            &hooks,
            None,
            "manual_sync",
            vec![],
            vec![],
            vec![],
            None,
        )
        .await;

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
        let out_file =
            std::env::temp_dir().join(format!("chaldea-gwhook-cmd-{}.txt", std::process::id()));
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
        let active = vec![sample_endpoint(
            "glm53f",
            "GLM-5.3-Flash",
            "http://192.0.2.12:7777",
        )];
        let report = fire_hooks(
            &state,
            &hooks,
            None,
            "models_changed",
            vec!["GLM-5.3-Flash".into()],
            vec![],
            active,
            None,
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

    #[tokio::test]
    async fn split_url_validation_curl_config_and_keep_alive_webhook() {
        // 1. split_http_url strips fragments and handles query without slash.
        assert_eq!(
            split_http_url("http://192.0.2.10:8080?refresh=1#frag"),
            Some(("192.0.2.10".into(), 8080, "/?refresh=1".into()))
        );
        assert_eq!(
            split_http_url("http://192.0.2.10:8080/api/sync?x=1#top"),
            Some(("192.0.2.10".into(), 8080, "/api/sync?x=1".into()))
        );

        // 2. Duplicate names (including names containing `#N`) are guaranteed collision-free
        //    and flagged by validate_hooks (R-1 & R-5).
        let dup_hooks = vec![
            GatewayHookConfig {
                name: "foo".into(),
                enabled: true,
                kind: GatewayHookKind::Webhook,
                url: Some("http://127.0.0.1:8080/sync".into()),
                token: Some("inline".into()),
                token_env: Some("ENV_TOK".into()),
                ..GatewayHookConfig::default()
            },
            GatewayHookConfig {
                name: "foo".into(),
                enabled: true,
                kind: GatewayHookKind::Command,
                command: vec![],
                ..GatewayHookConfig::default()
            },
            GatewayHookConfig {
                name: "foo#2".into(),
                enabled: true,
                kind: GatewayHookKind::Webhook,
                url: Some("http://127.0.0.1:8080/sync2".into()),
                ..GatewayHookConfig::default()
            },
        ];
        let eff = effective_hook_names(&dup_hooks);
        assert_eq!(eff, vec!["foo", "foo#2", "foo#2#2"]);
        let unique: BTreeSet<&String> = eff.iter().collect();
        assert_eq!(
            unique.len(),
            dup_hooks.len(),
            "names must be strictly unique"
        );
        let warns = validate_hooks(&dup_hooks);
        assert!(warns.iter().any(|w| w.contains("duplicate")));
        assert!(warns.iter().any(|w| w.contains("contains '#'")));
        assert!(
            warns
                .iter()
                .any(|w| w.contains("both 'token' and 'token_env'"))
        );
        assert!(warns.iter().any(|w| w.contains("empty 'command'")));

        // 2b. Per-hook locks (R-4): a slow hook must not block an unrelated fast hook.
        let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_addr = slow_listener.local_addr().unwrap();
        let slow_srv = tokio::spawn(async move {
            let (mut sock, _) = slow_listener.accept().await.unwrap();
            let mut b = [0u8; 512];
            let _ = sock.read(&mut b).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
        });
        let fast_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fast_addr = fast_listener.local_addr().unwrap();
        let fast_srv = tokio::spawn(async move {
            let (mut sock, _) = fast_listener.accept().await.unwrap();
            let mut b = [0u8; 512];
            let _ = sock.read(&mut b).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
        });
        let iso_state = Arc::new(GatewayState::default());
        let iso_hooks = vec![
            GatewayHookConfig {
                name: "slow".into(),
                enabled: true,
                kind: GatewayHookKind::Webhook,
                url: Some(format!("http://{slow_addr}/slow")),
                timeout_seconds: 5,
                ..GatewayHookConfig::default()
            },
            GatewayHookConfig {
                name: "fast".into(),
                enabled: true,
                kind: GatewayHookKind::Webhook,
                url: Some(format!("http://{fast_addr}/fast")),
                timeout_seconds: 5,
                ..GatewayHookConfig::default()
            },
        ];
        let s1 = iso_state.clone();
        let h1 = iso_hooks.clone();
        let slow_task = tokio::spawn(async move {
            fire_hooks(
                &s1,
                &h1,
                Some("slow"),
                "manual_sync",
                vec![],
                vec![],
                vec![],
                None,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let fast_started = Instant::now();
        let fast_report = fire_hooks(
            &iso_state,
            &iso_hooks,
            Some("fast"),
            "manual_sync",
            vec![],
            vec![],
            vec![],
            None,
        )
        .await;
        assert!(fast_report.results[0].ok);
        assert!(
            fast_started.elapsed() < Duration::from_secs(1),
            "fast hook must not queue behind unrelated slow hook"
        );
        slow_task.abort();
        slow_srv.abort();
        fast_srv.abort();

        // 3. write_curl_headers_config escapes values, filters hop/host headers, sets 0600, cleans up.
        let mut hdrs = BTreeMap::new();
        hdrs.insert("Host".into(), "evil.example".into());
        hdrs.insert("Content-Length".into(), "999".into());
        hdrs.insert("X-Custom".into(), "a\"b\\c\r\nInjected: 1".into());
        let path = {
            let guard = write_curl_headers_config(Some("tok\"1"), &hdrs, true).unwrap();
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&guard.0).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            let txt = std::fs::read_to_string(&guard.0).unwrap();
            assert!(!txt.contains("evil.example"));
            assert!(!txt.contains("Content-Length"));
            assert!(txt.contains("header = \"X-Custom: a\\\"b\\\\cInjected: 1\""));
            assert!(txt.contains("header = \"Authorization: Bearer tok\\\"1\""));
            guard.0.clone()
        };
        assert!(
            !path.exists(),
            "TempFileGuard must delete curl config on drop"
        );

        // 4. Keep-alive HTTP server that ignores `Connection: close` still returns 200 immediately.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ka_srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
                )
                .await;
            // Hold socket open far longer than the webhook timeout to prove we don't hang on EOF.
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let started = Instant::now();
        let status = send_http_webhook(
            &format!("http://{addr}/ping"),
            "POST",
            None,
            &BTreeMap::new(),
            "",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert!(started.elapsed() < Duration::from_secs(2));
        ka_srv.abort();
    }
}
