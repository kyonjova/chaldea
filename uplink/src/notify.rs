//! Best-effort `ntfy` notifications for start failures and unexpected serving-group exits.
//!
//! Uses Uplink's shared non-redirecting `reqwest` client (`crate::http::no_redirect_client`)
//! for both `http://` and `https://` topics so Bearer tokens stay strictly in memory and never
//! touch disk.

use std::time::{Duration, Instant};

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};

use crate::config::NotifyConfig;
use crate::http::{format_reqwest_error, no_redirect_client, read_bounded_bytes};

const SEND_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ERROR_BYTES: usize = 4 * 1024;
const MAX_ERROR_DETAIL_CHARS: usize = 180;

pub const NTFY_TOPIC_URL_ERROR: &str = "ntfy topic URL must include a topic path (for example https://ntfy.example/chaldea) with no trailing slash";
pub const BEARER_PREFIX_ERROR: &str =
    "ntfy bearer token must be the raw token without a leading 'Bearer ' prefix";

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

/// Validate an `ntfy` topic URL: requires `http://` or `https://`, a host, no trailing slash
/// or empty/dot/normalized segments, and a final topic segment of 1..=64 ASCII `[A-Za-z0-9_-]`
/// characters.
pub fn validate_ntfy_topic_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 512
        || trimmed
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace())
        || !(trimmed.starts_with("http://") || trimmed.starts_with("https://"))
    {
        return Err(NTFY_TOPIC_URL_ERROR.to_owned());
    }
    let after_scheme = trimmed
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or("");
    let raw_before_query = after_scheme.split(['?', '#']).next().unwrap_or("");
    if raw_before_query.contains('\\') {
        return Err(NTFY_TOPIC_URL_ERROR.to_owned());
    }
    let Some((raw_authority, raw_path_tail)) = raw_before_query.split_once('/') else {
        return Err(NTFY_TOPIC_URL_ERROR.to_owned());
    };
    if raw_authority.is_empty() || raw_path_tail.is_empty() || raw_path_tail.ends_with('/') {
        return Err(NTFY_TOPIC_URL_ERROR.to_owned());
    }
    let parsed = reqwest::Url::parse(trimmed).map_err(|_| NTFY_TOPIC_URL_ERROR.to_owned())?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(NTFY_TOPIC_URL_ERROR.to_owned());
    }
    let Some(parsed_tail) = parsed.path().strip_prefix('/') else {
        return Err(NTFY_TOPIC_URL_ERROR.to_owned());
    };
    // Reject any path altered by WHATWG normalization (e.g. `/./`, `/../`, `/%2e%2e/`).
    if parsed_tail != raw_path_tail {
        return Err(NTFY_TOPIC_URL_ERROR.to_owned());
    }
    let mut last_segment = "";
    for segment in parsed_tail.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(NTFY_TOPIC_URL_ERROR.to_owned());
        }
        last_segment = segment;
    }
    if last_segment.is_empty()
        || last_segment.len() > 64
        || !last_segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(NTFY_TOPIC_URL_ERROR.to_owned());
    }
    Ok(trimmed.to_owned())
}

/// Return `true` when `raw` begins with a redundant `Bearer ` prefix (ASCII case-insensitive).
pub fn has_bearer_prefix(raw: &str) -> bool {
    let s = raw.trim_start();
    s.len() > 6
        && s.is_char_boundary(6)
        && s[..6].eq_ignore_ascii_case("bearer")
        && s[6..].starts_with(char::is_whitespace)
}

/// Trim surrounding whitespace and defensively strip any redundant leading `Bearer ` prefix.
pub fn normalize_bearer_token(raw: &str) -> &str {
    let mut s = raw.trim_start();
    while has_bearer_prefix(s) {
        s = s[6..].trim_start();
    }
    s.trim_end()
}

fn redact_token_boundary(text: &str, needle: &str) -> String {
    if needle.is_empty() {
        return text.to_owned();
    }
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'-';
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(idx) = rest.find(needle) {
        let before_ok = idx == 0 || !is_word(rest.as_bytes()[idx - 1]);
        let after_idx = idx + needle.len();
        let after_ok = after_idx == rest.len() || !is_word(rest.as_bytes()[after_idx]);
        if before_ok && after_ok {
            out.push_str(&rest[..idx]);
            out.push_str("<redacted>");
            rest = &rest[after_idx..];
        } else {
            let next_char_len = rest[idx..].chars().next().map_or(1, char::len_utf8);
            out.push_str(&rest[..idx + next_char_len]);
            rest = &rest[idx + next_char_len..];
        }
    }
    out.push_str(rest);
    out
}

fn redact_secret_value(text: &str, value: &str) -> String {
    if value.is_empty() {
        text.to_owned()
    } else if value.len() >= 4 {
        text.replace(value, "<redacted>")
    } else {
        redact_token_boundary(text, value)
    }
}

/// Parse and sanitize the JSON `"error"` field returned by `ntfy` on non-2xx responses.
///
/// Ignores non-JSON / HTML error pages, strips control characters, collapses whitespace,
/// redacts `raw_url`, `token`, credentials, query strings/values, fragments, and the topic
/// segment, and caps at 180 characters.
pub fn extract_ntfy_error_detail(
    body: &[u8],
    raw_url: &str,
    token: Option<&str>,
) -> Option<String> {
    let bounded = &body[..body.len().min(MAX_ERROR_BYTES)];
    let parsed: serde_json::Value = serde_json::from_slice(bounded).ok()?;
    let raw_error = parsed.as_object()?.get("error")?.as_str()?;

    let mut sanitized = raw_error.to_owned();
    let trimmed_url = raw_url.trim();
    if !trimmed_url.is_empty() {
        sanitized = sanitized.replace(trimmed_url, "<redacted>");
    }
    if let Some(tok) = token {
        let trimmed_tok = tok.trim();
        if !trimmed_tok.is_empty() {
            sanitized = sanitized.replace(trimmed_tok, "<redacted>");
        }
        let norm_tok = normalize_bearer_token(tok);
        if !norm_tok.is_empty() && norm_tok != trimmed_tok {
            sanitized = sanitized.replace(norm_tok, "<redacted>");
        }
    }
    if let Ok(url) = reqwest::Url::parse(trimmed_url) {
        if let Some(pw) = url.password().filter(|s| !s.is_empty()) {
            sanitized = sanitized.replace(pw, "<redacted>");
        }
        if let Some(query) = url.query().filter(|s| !s.is_empty()) {
            sanitized = redact_secret_value(&sanitized, query);
        }
        for (_, val) in url.query_pairs() {
            if !val.is_empty() {
                sanitized = redact_secret_value(&sanitized, val.as_ref());
            }
        }
        if let Some(fragment) = url.fragment().filter(|s| !s.is_empty()) {
            sanitized = redact_secret_value(&sanitized, fragment);
        }
        let path = url.path();
        if path.len() > 1 {
            sanitized = sanitized.replace(path, "/<redacted>");
        }
        if let Some(topic) = path
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
        {
            sanitized = redact_secret_value(&sanitized, topic);
        }
    }

    let mut cleaned = String::with_capacity(sanitized.len());
    let mut prev_space = true;
    for ch in sanitized.chars() {
        if ch == '\r' || ch == '\n' || ch == '\t' || ch.is_whitespace() {
            if !prev_space {
                cleaned.push(' ');
                prev_space = true;
            }
        } else if !ch.is_control() {
            cleaned.push(ch);
            prev_space = false;
        }
    }
    let cleaned = cleaned.trim();
    if cleaned.is_empty() {
        return None;
    }
    if cleaned.chars().count() > MAX_ERROR_DETAIL_CHARS {
        let mut truncated: String = cleaned.chars().take(MAX_ERROR_DETAIL_CHARS - 1).collect();
        let trimmed_len = truncated.trim_end().len();
        truncated.truncate(trimmed_len);
        truncated.push('…');
        Some(truncated)
    } else {
        Some(cleaned.to_owned())
    }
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
    let url = validate_ntfy_topic_url(raw_url)?;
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
    send_request(&url, token.as_deref(), &title, "default", "bell", body).await?;
    Ok(NotifyTestOutcome {
        ntfy_url_redacted: crate::gateway::redact_secret_url(&url),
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
    let url = validate_ntfy_topic_url(raw_url)?;
    let parsed = reqwest::Url::parse(&url).map_err(|_| {
        format!(
            "invalid ntfy_url: {}",
            crate::gateway::redact_secret_url(&url)
        )
    })?;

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
    if let Some(tok) = token.map(normalize_bearer_token).filter(|s| !s.is_empty()) {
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
            .map_err(|e| format_reqwest_error(&url, e))?;
        let status = resp.status().as_u16();
        let body_bytes = read_bounded_bytes(resp, MAX_ERROR_BYTES)
            .await
            .map(|(bytes, _)| bytes)
            .unwrap_or_default();
        if !(200..300).contains(&status) {
            if let Some(detail) = extract_ntfy_error_detail(&body_bytes, &url, token) {
                return Err(format!("ntfy returned HTTP {status}: {detail}"));
            }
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

    #[test]
    fn validate_ntfy_topic_url_accepts_valid_and_rejects_missing_or_malformed_topics() {
        for valid in [
            "https://ntfy.example.com/chaldea",
            "  https://ntfy.example.com/chaldea  ",
            "http://192.0.2.23:2586/chaldea_alerts-1",
            "https://proxy.example.com/ntfy/chaldea",
            "https://proxy.example.com/a/b/topic_99",
        ] {
            let normalized = validate_ntfy_topic_url(valid).unwrap_or_else(|e| {
                panic!("expected valid URL {valid:?}, got error: {e}");
            });
            assert_eq!(normalized, valid.trim());
        }

        let too_long_topic = format!("https://ntfy.example.com/{}", "a".repeat(65));
        for invalid in [
            "",
            "   ",
            "https://ntfy.example.com",
            "https://ntfy.example.com/",
            "https://ntfy.example.com/chaldea/",
            "https://ntfy.example.com//chaldea",
            "https://ntfy.example.com/ntfy/./chaldea",
            "https://ntfy.example.com/ntfy/../chaldea",
            "https://ntfy.example.com/.",
            "https://ntfy.example.com/..",
            "https://ntfy.example.com/bad.topic!",
            "https://ntfy.example.com/bad topic",
            "ftp://ntfy.example.com/chaldea",
            "https://ntfy.example.com/chal\ndea",
            "https://ntfy.example.com/chal\x07dea",
            "https:///ntfy.example.com/chaldea",
            "https://ntfy.example.com/a\\..\\chaldea",
            "https://ntfy.example.com/a/%2e%2e/chaldea",
            too_long_topic.as_str(),
        ] {
            let err = validate_ntfy_topic_url(invalid)
                .expect_err(&format!("expected error for {invalid:?}"));
            assert!(
                err.contains("ntfy topic URL must include a topic path"),
                "unexpected error for {invalid:?}: {err}"
            );
        }
    }

    #[test]
    fn bearer_prefix_detection_and_normalization() {
        assert!(has_bearer_prefix("Bearer tk_123"));
        assert!(has_bearer_prefix("bearer tk_123"));
        assert!(has_bearer_prefix("  BEARER   tk_123  "));
        assert!(has_bearer_prefix("Bearer\ttk_123"));
        assert!(!has_bearer_prefix("tk_123"));
        assert!(!has_bearer_prefix("bearer_tk_123"));
        assert!(!has_bearer_prefix("Bearer"));

        assert_eq!(normalize_bearer_token("Bearer tk_123"), "tk_123");
        assert_eq!(normalize_bearer_token("  bearer   tk_123  "), "tk_123");
        assert_eq!(normalize_bearer_token("Bearer Bearer tk_123"), "tk_123");
        assert_eq!(normalize_bearer_token("tk_123"), "tk_123");
        assert_eq!(normalize_bearer_token("Bearer   "), "");
    }

    #[test]
    fn extract_ntfy_error_detail_parses_json_redacts_secrets_and_ignores_html() {
        let url = "https://user:pw123@ntfy.example.com/secret-topic-42";
        let body = br#"{"code":40014,"http":400,"error":"invalid request: json body invalid"}"#;
        assert_eq!(
            extract_ntfy_error_detail(body, url, Some("tk_supersecret")).as_deref(),
            Some("invalid request: json body invalid")
        );

        let leaky = format!(
            r#"{{"code":40301,"http":403,"error":"forbidden for {url} on secret-topic-42 with token tk_supersecret\nand\tcontrols\u0007"}}"#
        );
        let detail =
            extract_ntfy_error_detail(leaky.as_bytes(), url, Some("Bearer tk_supersecret"))
                .expect("expected sanitized detail");
        assert!(!detail.contains("secret-topic-42"), "{detail}");
        assert!(!detail.contains("tk_supersecret"), "{detail}");
        assert!(!detail.contains("pw123"), "{detail}");
        assert!(!detail.contains('\n'), "{detail}");
        assert!(!detail.contains('\x07'), "{detail}");
        assert!(detail.contains("<redacted>"), "{detail}");

        // HTML proxy error page -> None (caller falls back to HTTP status only).
        assert_eq!(
            extract_ntfy_error_detail(b"<html><body>502 Bad Gateway</body></html>", url, None),
            None
        );
        // Missing/empty error field -> None.
        assert_eq!(
            extract_ntfy_error_detail(br#"{"code":400}"#, url, None),
            None
        );

        // Long error messages are capped at 180 chars with ellipsis.
        let long_msg = format!(r#"{{"error":"{}"}}"#, "x".repeat(260));
        let capped = extract_ntfy_error_detail(long_msg.as_bytes(), url, None).unwrap();
        assert!(capped.chars().count() <= 180, "{capped}");
        assert!(capped.ends_with('…'), "{capped}");

        // Query strings, decoded query values, and fragments are redacted without mangling short numbers.
        let query_url =
            "https://ntfy.example.com/chaldea?auth=tk_query_secret&priority=1#frag_secret";
        let echo_path_and_query =
            br#"{"code":40301,"http":403,"error":"denied /chaldea?auth=tk_query_secret&priority=1 for tk_query_secret (code 100) #frag_secret"}"#;
        let query_detail = extract_ntfy_error_detail(echo_path_and_query, query_url, None)
            .expect("expected sanitized detail");
        assert!(!query_detail.contains("tk_query_secret"), "{query_detail}");
        assert!(
            !query_detail.contains("auth=tk_query_secret"),
            "{query_detail}"
        );
        assert!(!query_detail.contains("frag_secret"), "{query_detail}");
        assert!(!query_detail.contains("chaldea"), "{query_detail}");
        assert!(query_detail.contains("code 100"), "{query_detail}");
    }

    #[tokio::test]
    async fn send_test_strips_redundant_bearer_prefix_and_surfaces_sanitized_json_error() {
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let cap = captured.clone();
        let app = axum::Router::new()
            .route(
                "/chaldea",
                axum::routing::post(move |headers: axum::http::HeaderMap| {
                    let cap = cap.clone();
                    async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        cap.lock().unwrap().push(auth);
                        axum::http::StatusCode::OK
                    }
                }),
            )
            .route(
                "/json-err-topic",
                axum::routing::post(|| async {
                    (
                        axum::http::StatusCode::BAD_REQUEST,
                        r#"{"code":40014,"http":400,"error":"invalid request: json body invalid for json-err-topic and tk_hide"}"#,
                    )
                }),
            )
            .route(
                "/html-err-topic",
                axum::routing::post(|| async {
                    (
                        axum::http::StatusCode::BAD_GATEWAY,
                        "<html><body>502 Bad Gateway</body></html>",
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        // 1. Hand-edited config with leading `Bearer ` normalizes to a single Bearer header.
        let cfg = NotifyConfig {
            ntfy_url: Some(format!("http://{addr}/chaldea")),
            token: Some("Bearer tk_hand_edited".into()),
            ..NotifyConfig::default()
        };
        send_test(&cfg, None, None).await.unwrap();
        assert_eq!(*captured.lock().unwrap(), vec!["Bearer tk_hand_edited"]);

        // 2. JSON error body is surfaced with topic and token redacted.
        let err_cfg = NotifyConfig {
            ntfy_url: Some(format!("http://{addr}/json-err-topic")),
            token: Some("tk_hide".into()),
            ..NotifyConfig::default()
        };
        let err = send_test(&err_cfg, None, None).await.unwrap_err();
        assert!(
            err.starts_with("ntfy returned HTTP 400: invalid request: json body invalid"),
            "{err}"
        );
        assert!(!err.contains("json-err-topic"), "{err}");
        assert!(!err.contains("tk_hide"), "{err}");

        // 3. HTML proxy error falls back to bare HTTP status.
        let html_cfg = NotifyConfig {
            ntfy_url: Some(format!("http://{addr}/html-err-topic")),
            ..NotifyConfig::default()
        };
        let html_err = send_test(&html_cfg, None, None).await.unwrap_err();
        assert_eq!(html_err, "ntfy returned HTTP 502");

        server.abort();
    }
}
