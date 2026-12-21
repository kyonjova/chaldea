//! Outbound gateway sync hooks (`[[gateway_hook]]` in `uplink.toml`).
//!
//! Whenever the set of actively serving HyperFlare models changes (start, stop, switch,
//! external launch, or unexpected crash) — or when an operator calls `POST /api/gateway/sync` —
//! Uplink delivers a structured topology update to each enabled hook:
//!
//! - `kind = "webhook"`: sends an HTTP/HTTPS `POST` or `PUT` request via Uplink's shared
//!   non-redirecting `reqwest` client (tokens and custom headers stay strictly in memory).
//! - `kind = "command"`: runs an operator-configured command with `CHALDEA_EVENT`,
//!   `CHALDEA_ACTIVE_MODELS`, `CHALDEA_ADDED_MODELS`, `CHALDEA_REMOVED_MODELS`, and
//!   `CHALDEA_MODELS_JSON` in its environment.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reqwest::Method as HttpMethod;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::process::Command;

use crate::api::App;
use crate::config::{GatewayHookConfig, GatewayHookKind, GatewayHookPayload};
use crate::http::{ensure_http_url, format_reqwest_error, no_redirect_client, read_bounded_bytes};
use crate::metrics::ActiveModelEndpoint;

const WATCH_POLL: Duration = Duration::from_millis(500);
const SLIDING_DEBOUNCE: Duration = Duration::from_millis(1500);
const ENRICH_GRACE: Duration = Duration::from_millis(2500);
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_ERROR_SNIPPET: usize = 240;

use crate::util::now_millis;

fn sanitize_header(s: &str) -> String {
    s.chars().filter(|&c| c != '\r' && c != '\n').collect()
}

fn sanitize_method(raw: &str) -> Result<HttpMethod, String> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "" | "POST" => Ok(HttpMethod::POST),
        "PUT" => Ok(HttpMethod::PUT),
        other => Err(format!(
            "unsupported webhook HTTP method '{other}' (use POST or PUT)"
        )),
    }
}

fn validate_webhook_url(url: &str) -> Result<reqwest::Url, String> {
    let trimmed = ensure_http_url(url, "webhook URL")?;
    let parsed = reqwest::Url::parse(trimmed)
        .map_err(|_| format!("invalid webhook url: {}", redact_secret_url(trimmed)))?;
    if parsed.host_str().is_none() {
        return Err(format!(
            "invalid webhook url: {}",
            redact_secret_url(trimmed)
        ));
    }
    Ok(parsed)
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
        .filter(|s| crate::util::is_valid_env_var_name(s))?;
    std::env::var(var)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

fn resolve_webhook_headers(hook: &GatewayHookConfig) -> Result<BTreeMap<String, String>, String> {
    let mut merged = hook.headers.clone();
    for (header_name, env_var) in &hook.header_envs {
        let name = header_name.trim();
        let var = env_var.trim();
        if name.is_empty() {
            continue;
        }
        if var.is_empty() {
            return Err(format!(
                "gateway hook header '{name}' has an empty environment variable name in header_envs"
            ));
        }
        if !crate::util::is_valid_env_var_name(var) {
            return Err(format!(
                "gateway hook header '{name}' has an invalid environment variable name in header_envs (use an env var identifier, not a literal secret)"
            ));
        }
        let val = std::env::var(var)
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                format!(
                    "gateway hook header '{name}' references unset or empty environment variable '{var}'"
                )
            })?;
        // Replace any case-insensitive duplicate static header so we never send two Authorization headers.
        let dupes: Vec<String> = merged
            .keys()
            .filter(|k| k.eq_ignore_ascii_case(name))
            .cloned()
            .collect();
        for d in dupes {
            merged.remove(&d);
        }
        merged.insert(name.to_owned(), val);
    }
    Ok(merged)
}

fn hook_has_auth(hook: &GatewayHookConfig) -> bool {
    hook.token.is_some()
        || hook.token_env.is_some()
        || hook
            .headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("authorization"))
        || hook
            .header_envs
            .keys()
            .any(|k| k.eq_ignore_ascii_case("authorization"))
}

fn raw_hook_name(hook: &GatewayHookConfig, idx: usize) -> String {
    let trimmed = hook.name.trim();
    if trimmed.is_empty() {
        format!("hook-{}", idx + 1)
    } else {
        trimmed.to_owned()
    }
}

/// Disambiguate a sequence of raw (possibly empty or duplicate) `[[gateway_hook]]` names using
/// the canonical `hook-<1-based-index>` fallback and `#2`, `#3`, ... collision suffixes.
pub fn disambiguate_hook_names<'a>(
    raw_names: impl IntoIterator<Item = Option<&'a str>>,
) -> Vec<String> {
    let mut used: BTreeSet<String> = BTreeSet::new();
    raw_names
        .into_iter()
        .enumerate()
        .map(|(idx, raw)| {
            let base = raw
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("hook-{}", idx + 1));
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

/// Compute deterministic, guaranteed collision-free names for configured `[[gateway_hook]]` entries.
pub fn effective_hook_names(hooks: &[GatewayHookConfig]) -> Vec<String> {
    disambiguate_hook_names(hooks.iter().map(|h| Some(h.name.as_str())))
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
                            "gateway hook '{base}' has unsupported webhook URL scheme '{}'",
                            redact_secret_url(u)
                        ));
                    }
                    Some(u) if validate_webhook_url(u).is_err() => {
                        warnings.push(format!(
                            "gateway hook '{base}' has invalid webhook URL '{}'",
                            redact_secret_url(u)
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
                if let Some(var) = hook
                    .token_env
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    && !crate::util::is_valid_env_var_name(var)
                {
                    warnings.push(format!(
                        "gateway hook '{base}' token_env is not a valid environment variable identifier (use an env var name, not a literal secret)"
                    ));
                }
                for (header_name, env_var) in &hook.header_envs {
                    let name = header_name.trim();
                    let var = env_var.trim();
                    if name.is_empty() {
                        warnings.push(format!(
                            "gateway hook '{base}' has an empty header name in header_envs"
                        ));
                    } else if var.is_empty() {
                        warnings.push(format!(
                            "gateway hook '{base}' header_envs.{name} has an empty environment variable name"
                        ));
                    } else if !crate::util::is_valid_env_var_name(var) {
                        warnings.push(format!(
                            "gateway hook '{base}' header_envs.{name} is not a valid environment variable identifier (use an env var name, not a literal secret)"
                        ));
                    } else if std::env::var(var).ok().is_none_or(|v| v.trim().is_empty()) {
                        warnings.push(format!(
                            "gateway hook '{base}' header_envs.{name} references unset environment variable '{var}'"
                        ));
                    }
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
                    "has_token": hook_has_auth(hook),
                    "header_envs": hook
                        .header_envs
                        .iter()
                        .map(|(k, v)| (k.as_str(), crate::util::sanitize_env_var_display(v)))
                        .collect::<BTreeMap<_, _>>(),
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

/// Strip userinfo (`user:pass@`) and query/fragment tokens from a URL while preserving normal
/// repository or service paths (e.g. `https://github.com/org/repo.git` and `git@host:org/repo.git`
/// are returned unchanged, whereas `https://user:token@github.com/org/repo.git` becomes
/// `https://<redacted>@github.com/org/repo.git`).
pub fn redact_url_credentials(url: &str) -> String {
    let trimmed = url.trim();
    if trimmed.starts_with("git@") {
        return trimmed.to_owned();
    }
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return trimmed.to_owned();
    };
    let (authority, tail) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let clean_authority = match authority.rsplit_once('@') {
        Some((_, host_port)) => format!("<redacted>@{host_port}"),
        None => authority.to_owned(),
    };
    let clean_tail = match tail.find(['?', '#']) {
        Some(idx) => format!("{}?<redacted>", &tail[..idx]),
        None => tail.to_owned(),
    };
    format!("{scheme}://{clean_authority}{clean_tail}")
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
    let headers = resolve_webhook_headers(hook).map_err(|e| (None, e))?;
    send_webhook_request(url, method, token.as_deref(), &headers, body, timeout).await
}

fn build_webhook_headers(
    token: Option<&str>,
    headers: &BTreeMap<String, String>,
    has_body: bool,
) -> Result<HeaderMap, String> {
    let mut map = HeaderMap::new();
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
        let Ok(name) = HeaderName::from_bytes(k_trim.as_bytes()) else {
            continue;
        };
        let Ok(val) = HeaderValue::from_str(&sanitize_header(v)) else {
            continue;
        };
        if name == CONTENT_TYPE {
            has_ct = true;
        }
        if name == AUTHORIZATION {
            has_auth = true;
        }
        map.insert(name, val);
    }
    if has_body && !has_ct {
        map.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    }
    if !has_auth && let Some(tok) = token {
        let auth_val = format!("Bearer {}", sanitize_header(tok));
        let hv = HeaderValue::from_str(&auth_val)
            .map_err(|_| "invalid characters in webhook bearer token".to_owned())?;
        map.insert(AUTHORIZATION, hv);
    }
    Ok(map)
}

async fn send_webhook_request(
    url: &str,
    method: HttpMethod,
    token: Option<&str>,
    headers: &BTreeMap<String, String>,
    body: &str,
    timeout: Duration,
) -> Result<u16, (Option<u16>, String)> {
    let parsed = validate_webhook_url(url).map_err(|e| (None, e))?;
    let req_headers =
        build_webhook_headers(token, headers, !body.is_empty()).map_err(|e| (None, e))?;

    tokio::time::timeout(timeout, async {
        let mut req = no_redirect_client()
            .request(method, parsed)
            .timeout(timeout)
            .headers(req_headers);
        if !body.is_empty() {
            req = req.body(body.to_owned());
        }
        let resp = req
            .send()
            .await
            .map_err(|e| (None, format_reqwest_error(url, e)))?;
        let status = resp.status().as_u16();
        if (200..300).contains(&status) {
            // Drain up to a tiny cap so keep-alive connections can be reused without blocking.
            let _ = tokio::time::timeout(
                Duration::from_millis(250).min(timeout),
                read_bounded_bytes(resp, 4 * 1024),
            )
            .await;
            return Ok(status);
        }
        let body_bytes = tokio::time::timeout(
            Duration::from_secs(1).min(timeout),
            read_bounded_bytes(resp, MAX_RESPONSE_BYTES),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .map(|(b, _)| b)
        .unwrap_or_default();
        let body_snippet: String = String::from_utf8_lossy(&body_bytes)
            .trim()
            .chars()
            .take(MAX_ERROR_SNIPPET)
            .collect();
        let detail = if body_snippet.is_empty() {
            format!("webhook returned HTTP {status}")
        } else {
            format!("webhook returned HTTP {status}: {body_snippet}")
        };
        Err((Some(status), detail))
    })
    .await
    .map_err(|_| {
        (
            None,
            format!("webhook timed out after {}s", timeout.as_secs()),
        )
    })?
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
        .env("CHALDEA_MODELS_JSON", payload_json);
    const MAX_HOOK_OUTPUT_BYTES: usize = 64 * 1024;
    let out =
        match crate::proc_runner::run_bounded_output(cmd, timeout, MAX_HOOK_OUTPUT_BYTES).await {
            Ok(crate::proc_runner::BoundedOutcome::Exited(out)) => out,
            Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
                return Err(format!("command timed out after {}s", timeout.as_secs()));
            }
            Err(crate::proc_runner::RunError::Spawn(msg)) => {
                return Err(format!("cannot start command '{prog}': {msg}"));
            }
            Err(crate::proc_runner::RunError::Wait(msg)) => {
                return Err(format!("command error: {msg}"));
            }
        };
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
            model_meta: None,
            active_requests: 0,
            pending_requests: 0,
            sleeping: false,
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
    async fn webhook_url_validation_headers_and_keep_alive_webhook() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // 1. validate_webhook_url accepts http/https URLs and rejects unsupported schemes.
        assert!(validate_webhook_url("http://192.0.2.10:8080?refresh=1#frag").is_ok());
        assert!(validate_webhook_url("https://192.0.2.10:8080/api/sync?x=1#top").is_ok());
        assert!(validate_webhook_url("ftp://192.0.2.10/sync").is_err());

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

        // 2b. Per-hook locks: a slow hook must not block an unrelated fast hook.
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

        // 3. build_webhook_headers filters hop/host headers, strips CR/LF, and sets Bearer token.
        let mut hdrs = BTreeMap::new();
        hdrs.insert("Host".into(), "evil.example".into());
        hdrs.insert("Content-Length".into(), "999".into());
        hdrs.insert("X-Custom".into(), "a\"b\\c\r\nInjected: 1".into());
        let built = build_webhook_headers(Some("tok\"1"), &hdrs, true).unwrap();
        assert!(built.get("host").is_none());
        assert!(built.get("content-length").is_none());
        assert_eq!(
            built.get("x-custom").unwrap().to_str().unwrap(),
            "a\"b\\cInjected: 1"
        );
        assert_eq!(
            built.get(CONTENT_TYPE).unwrap().to_str().unwrap(),
            "application/json"
        );
        assert_eq!(
            built.get(AUTHORIZATION).unwrap().to_str().unwrap(),
            "Bearer tok\"1"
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
        let status = send_webhook_request(
            &format!("http://{addr}/ping"),
            HttpMethod::POST,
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

    #[test]
    fn header_envs_resolves_overrides_and_errors_when_unset() {
        let var_name = "CHALDEA_TEST_GATEWAY_HDR_ENV_AUTH";
        // SAFETY: unique test-only environment variable name.
        unsafe { std::env::set_var(var_name, "Basic dXNlcjpwYXNz") };
        let mut hook = GatewayHookConfig {
            name: "bifrost".into(),
            enabled: true,
            kind: GatewayHookKind::Webhook,
            url: Some("http://192.0.2.20:8080/refresh".into()),
            ..GatewayHookConfig::default()
        };
        hook.headers
            .insert("authorization".into(), "Basic old".into());
        hook.header_envs
            .insert("Authorization".into(), var_name.into());

        let resolved = resolve_webhook_headers(&hook).unwrap();
        assert_eq!(
            resolved.get("Authorization").map(String::as_str),
            Some("Basic dXNlcjpwYXNz")
        );
        assert!(
            !resolved.contains_key("authorization"),
            "case-insensitive duplicate must be replaced"
        );
        assert!(hook_has_auth(&hook));
        let dbg = format!("{hook:?}");
        assert!(
            !dbg.contains("dXNlcjpwYXNz"),
            "Debug must not leak env header value"
        );
        assert!(dbg.contains(var_name));

        // Unset env var returns a clear error naming the header and variable.
        hook.header_envs
            .insert("X-Extra".into(), "CHALDEA_DEFINITELY_UNSET_VAR_999".into());
        let err = resolve_webhook_headers(&hook).unwrap_err();
        assert!(err.contains("X-Extra") && err.contains("CHALDEA_DEFINITELY_UNSET_VAR_999"));
        let warns = validate_hooks(std::slice::from_ref(&hook));
        assert!(
            warns
                .iter()
                .any(|w| w.contains("CHALDEA_DEFINITELY_UNSET_VAR_999"))
        );

        // Literal secret accidentally pasted into header_envs / token_env must be rejected & redacted.
        let mut misconfigured = GatewayHookConfig {
            name: "bad-hook".into(),
            enabled: true,
            kind: GatewayHookKind::Webhook,
            url: Some("http://192.0.2.20:8080/refresh".into()),
            token_env: Some("Bearer super-secret-tok".into()),
            ..GatewayHookConfig::default()
        };
        misconfigured
            .header_envs
            .insert("Authorization".into(), "Basic YWRtaW46c2VjcmV0".into());
        let bad_dbg = format!("{misconfigured:?}");
        assert!(!bad_dbg.contains("YWRtaW46c2VjcmV0"));
        assert!(!bad_dbg.contains("super-secret-tok"));
        assert!(bad_dbg.contains("<invalid-env-var-name>"));
        let bad_err = resolve_webhook_headers(&misconfigured).unwrap_err();
        assert!(!bad_err.contains("YWRtaW46c2VjcmV0"));
        let bad_warns = validate_hooks(std::slice::from_ref(&misconfigured));
        assert!(bad_warns.iter().all(|w| !w.contains("YWRtaW46c2VjcmV0")));
        assert!(bad_warns.iter().all(|w| !w.contains("super-secret-tok")));
        let mgr = GatewayState::default();
        let snap = mgr.snapshot(std::slice::from_ref(&misconfigured), &[]);
        let snap_str = snap.to_string();
        assert!(!snap_str.contains("YWRtaW46c2VjcmV0"));
        assert!(snap_str.contains("<invalid-env-var-name>"));

        unsafe { std::env::remove_var(var_name) };
    }
}
