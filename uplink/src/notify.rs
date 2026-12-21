//! Best-effort `ntfy` notifications for start failures and unexpected serving-group exits.
//!
//! Uses Uplink's shared non-redirecting `reqwest` client (`crate::http::no_redirect_client`)
//! for both `http://` and `https://` topics so Bearer tokens stay strictly in memory and never
//! touch disk.

use std::time::{Duration, Instant};

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};

use crate::config::NotifyConfig;
use crate::http::{ensure_http_url, format_reqwest_error, no_redirect_client, read_bounded_bytes};

const SEND_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ERROR_BYTES: usize = 4 * 1024;

pub const DEFAULT_TEST_TITLE: &str = "Chaldea: test notification";
pub const DEFAULT_TEST_MESSAGE: &str = "Test alert from Chaldea Uplink. Notifications are working.";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotifyTestOutcome {
    pub ntfy_url_redacted: String,
    pub latency_ms: u64,
}

fn sanitize_header(s: &str) -> String {
    s.chars().filter(|&c| c != '\r' && c != '\n').collect()
}

/// Send one `ntfy` notification when `[notify].ntfy_url` is configured. Errors are logged via
/// `tracing` and never fail the caller.
pub async fn send(
    config: &NotifyConfig,
    title: &str,
    priority: &str,
    tags: &str,
    body: &str,
) -> Result<(), String> {
    let Some(raw_url) = config
        .ntfy_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(());
    };
    let title = sanitize_header(title);
    let priority = sanitize_header(priority);
    let tags = sanitize_header(tags);

    let token = config.effective_token();
    let result = send_request(raw_url, token.as_deref(), &title, &priority, &tags, body).await;
    if let Err(err) = &result {
        tracing::warn!(error = %err, "notification delivery failed");
    }
    result
}

/// Send an explicit test `ntfy` notification, measuring latency and returning the redacted URL.
pub async fn send_test(
    config: &NotifyConfig,
    title: Option<&str>,
    message: Option<&str>,
) -> Result<NotifyTestOutcome, String> {
    send_test_with_env_lookup(config, title, message, |name| std::env::var(name).ok()).await
}

/// Like [`send_test`], with a custom environment lookup (e.g. process env + `uplink.env` fallback).
pub async fn send_test_with_env_lookup<F>(
    config: &NotifyConfig,
    title: Option<&str>,
    message: Option<&str>,
    env_lookup: F,
) -> Result<NotifyTestOutcome, String>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(raw_url) = config
        .ntfy_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err("notifications are not configured ([notify].ntfy_url is absent)".to_owned());
    };
    let url = ensure_http_url(raw_url, "ntfy_url")?;
    let title = sanitize_header(
        title
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_TEST_TITLE),
    );
    let body = message
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_TEST_MESSAGE);
    let token = config.effective_token_with(env_lookup);
    let started = Instant::now();
    send_request(url, token.as_deref(), &title, "default", "bell", body).await?;
    Ok(NotifyTestOutcome {
        ntfy_url_redacted: crate::gateway::redact_secret_url(url),
        latency_ms: started.elapsed().as_millis() as u64,
    })
}

async fn send_request(
    raw_url: &str,
    token: Option<&str>,
    title: &str,
    priority: &str,
    tags: &str,
    body: &str,
) -> Result<(), String> {
    let url = ensure_http_url(raw_url, "ntfy_url")?;
    let parsed = reqwest::Url::parse(url).map_err(|_| {
        format!(
            "invalid ntfy_url: {}",
            crate::gateway::redact_secret_url(url)
        )
    })?;
    if parsed.host_str().is_none() {
        return Err(format!(
            "invalid ntfy_url: {}",
            crate::gateway::redact_secret_url(url)
        ));
    }

    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    if let Ok(val) = HeaderValue::from_str(title) {
        headers.insert(HeaderName::from_static("title"), val);
    }
    if let Ok(val) = HeaderValue::from_str(priority) {
        headers.insert(HeaderName::from_static("priority"), val);
    }
    if let Ok(val) = HeaderValue::from_str(tags) {
        headers.insert(HeaderName::from_static("tags"), val);
    }
    if let Some(tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
        let auth_val = format!("Bearer {}", sanitize_header(tok));
        let hv = HeaderValue::from_str(&auth_val)
            .map_err(|_| "invalid characters in notify.token".to_owned())?;
        headers.insert(AUTHORIZATION, hv);
    }

    tokio::time::timeout(SEND_TIMEOUT, async {
        let resp = no_redirect_client()
            .post(parsed)
            .timeout(SEND_TIMEOUT)
            .headers(headers)
            .body(body.to_owned())
            .send()
            .await
            .map_err(|e| format_reqwest_error(url, e))?;
        let status = resp.status().as_u16();
        let _ = read_bounded_bytes(resp, MAX_ERROR_BYTES).await;
        if !(200..300).contains(&status) {
            return Err(format!("ntfy returned HTTP {status}"));
        }
        Ok(())
    })
    .await
    .map_err(|_| "ntfy request timed out".to_owned())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn sends_http_ntfy_notification_with_headers_and_body() {
        let captured = Arc::new(Mutex::new(None::<(String, String, String, String)>));
        let cap = captured.clone();
        let app = axum::Router::new().route(
            "/chaldea",
            axum::routing::post(move |headers: axum::http::HeaderMap, body: String| {
                let cap = cap.clone();
                async move {
                    let title = headers
                        .get("title")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    let prio = headers
                        .get("priority")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    *cap.lock().unwrap() = Some((title, prio, auth, body));
                    "ok"
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = NotifyConfig {
            ntfy_url: Some(format!("http://{addr}/chaldea")),
            token: Some("tk_secret".into()),
            ..NotifyConfig::default()
        };
        send(
            &cfg,
            "Chaldea Alert",
            "high",
            "warning",
            "glm53f exited (137)",
        )
        .await
        .unwrap();
        let got = captured.lock().unwrap().clone().unwrap();
        assert_eq!(got.0, "Chaldea Alert");
        assert_eq!(got.1, "high");
        assert_eq!(got.2, "Bearer tk_secret");
        assert_eq!(got.3, "glm53f exited (137)");
        server.abort();
    }
    #[test]
    fn effective_token_uses_configured_env_and_direct_token_precedence() {
        let name = "CHALDEA_TEST_NTFY_TOKEN_ENV";
        let lookup = |variable: &str| {
            if variable == name {
                Some("env-token".to_owned())
            } else {
                None
            }
        };
        let cfg = NotifyConfig {
            token_env: Some(name.into()),
            ..NotifyConfig::default()
        };
        assert_eq!(
            cfg.effective_token_with(lookup).as_deref(),
            Some("env-token")
        );
        let direct = NotifyConfig {
            token: Some("direct-token".into()),
            token_env: Some(name.into()),
            ..NotifyConfig::default()
        };
        assert_eq!(
            direct.effective_token_with(lookup).as_deref(),
            Some("direct-token")
        );
    }

    #[tokio::test]
    async fn send_test_delivers_and_returns_redacted_url_and_latency() {
        let captured = Arc::new(Mutex::new(None::<(String, String, String)>));
        let cap = captured.clone();
        let app = axum::Router::new().route(
            "/secret-topic-42",
            axum::routing::post(move |headers: axum::http::HeaderMap, body: String| {
                let cap = cap.clone();
                async move {
                    let title = headers
                        .get("title")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    *cap.lock().unwrap() = Some((title, auth, body));
                    "ok"
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = NotifyConfig {
            ntfy_url: Some(format!("http://{addr}/secret-topic-42")),
            token_env: Some("TEST_TOKEN_VAR".into()),
            ..NotifyConfig::default()
        };
        let outcome = send_test_with_env_lookup(&cfg, Some("Ping"), None, |var| {
            (var == "TEST_TOKEN_VAR").then(|| "env-secret-99".to_owned())
        })
        .await
        .unwrap();
        assert_eq!(
            outcome.ntfy_url_redacted,
            format!("http://{addr}/<redacted>")
        );
        assert!(!outcome.ntfy_url_redacted.contains("secret-topic-42"));
        let got = captured.lock().unwrap().clone().unwrap();
        assert_eq!(got.0, "Ping");
        assert_eq!(got.1, "Bearer env-secret-99");
        assert_eq!(got.2, DEFAULT_TEST_MESSAGE);

        let missing = send_test(&NotifyConfig::default(), None, None).await;
        assert!(missing.is_err());

        server.abort();
    }
}
