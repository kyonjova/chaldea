//! Best-effort `ntfy` notifications for start failures and unexpected serving-group exits.
//!
//! Sends plain HTTP directly over Tokio TCP (zero extra crate dependencies) and delegates
//! `https://` topics to `curl` so TLS works out of the box without bundling a TLS stack.

use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;

use crate::config::NotifyConfig;
use crate::prom::parse_http_url;

const SEND_TIMEOUT: Duration = Duration::from_secs(10);

fn sanitize_header(s: &str) -> String {
    s.chars()
        .filter(|&c| c != '\r' && c != '\n')
        .collect()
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

/// Send one `ntfy` notification when `[notify].ntfy_url` is configured. Errors are logged to
/// standard error and never fail the caller.
pub async fn send(
    config: &NotifyConfig,
    title: &str,
    priority: &str,
    tags: &str,
    body: &str,
) -> Result<(), String> {
    let Some(url) = config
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

    let result = if url.starts_with("http://") {
        send_http(url, config.token.as_deref(), &title, &priority, &tags, body).await
    } else if url.starts_with("https://") {
        send_curl(url, config.token.as_deref(), &title, &priority, &tags, body).await
    } else {
        Err(format!("unsupported ntfy_url scheme: {url}"))
    };
    if let Err(err) = &result {
        eprintln!("uplink: notification failed: {err}");
    }
    result
}

async fn send_http(
    url: &str,
    token: Option<&str>,
    title: &str,
    priority: &str,
    tags: &str,
    body: &str,
) -> Result<(), String> {
    let (host, port, path) =
        split_http_url(url).ok_or_else(|| format!("invalid ntfy_url: {url}"))?;
    tokio::time::timeout(SEND_TIMEOUT, async {
        let host_hdr = crate::prom::format_host_header(&host, port);
        let mut stream = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(|e| format!("cannot connect to {host_hdr}: {e}"))?;
        let mut req = format!(
            "POST {path} HTTP/1.1\r\nHost: {host_hdr}\r\nTitle: {title}\r\nPriority: {priority}\r\nTags: {tags}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        if let Some(tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
            req.push_str(&format!("Authorization: Bearer {}\r\n", sanitize_header(tok)));
        }
        req.push_str("\r\n");
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| format!("write error: {e}"))?;
        stream
            .write_all(body.as_bytes())
            .await
            .map_err(|e| format!("write error: {e}"))?;

        let mut resp = Vec::new();
        stream
            .take(64 * 1024)
            .read_to_end(&mut resp)
            .await
            .map_err(|e| format!("read error: {e}"))?;
        let status = std::str::from_utf8(&resp)
            .ok()
            .and_then(|s| s.lines().next())
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .unwrap_or(0);
        if !(200..300).contains(&status) {
            return Err(format!("ntfy returned HTTP {status}"));
        }
        Ok(())
    })
    .await
    .map_err(|_| "ntfy request timed out".to_owned())?
}

struct TempFileGuard(std::path::PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn write_curl_auth_config(token: &str) -> Result<TempFileGuard, String> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let mut nonce = [0u8; 8];
    getrandom::fill(&mut nonce).map_err(|e| format!("cannot generate nonce: {e}"))?;
    let hex: String = nonce.iter().map(|b| format!("{b:02x}")).collect();
    let path = std::env::temp_dir().join(format!(
        "chaldea-ntfy-{}-{hex}.cfg",
        std::process::id()
    ));
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(|e| format!("cannot create curl auth config: {e}"))?;
    let escaped = sanitize_header(token)
        .replace('\\', "\\\\")
        .replace('"', "\\\"");
    writeln!(f, "header = \"Authorization: Bearer {escaped}\"")
        .map_err(|e| format!("cannot write curl auth config: {e}"))?;
    Ok(TempFileGuard(path))
}

async fn send_curl(
    url: &str,
    token: Option<&str>,
    title: &str,
    priority: &str,
    tags: &str,
    body: &str,
) -> Result<(), String> {
    let mut cmd = Command::new("curl");
    cmd.args([
        "-fsS",
        "--max-time",
        "10",
        "-X",
        "POST",
        "-H",
        &format!("Title: {title}"),
        "-H",
        &format!("Priority: {priority}"),
        "-H",
        &format!("Tags: {tags}"),
        "--data-binary",
        "@-",
    ]);
    let _auth_guard = if let Some(tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
        let guard = write_curl_auth_config(tok)?;
        cmd.arg("-K").arg(&guard.0);
        Some(guard)
    } else {
        None
    };
    cmd.arg("--")
        .arg(url)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("cannot run curl for https ntfy: {e}"))?;
    let body_bytes = body.as_bytes().to_vec();
    let out = tokio::time::timeout(SEND_TIMEOUT, async {
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(&body_bytes).await;
            drop(stdin);
        }
        child.wait_with_output().await
    })
    .await
    .map_err(|_| "curl ntfy timed out".to_owned())?
    .map_err(|e| format!("curl error: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "curl failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(())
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
        send(&cfg, "Chaldea Alert", "high", "warning", "glm53f exited (137)")
            .await
            .unwrap();
        let got = captured.lock().unwrap().clone().unwrap();
        assert_eq!(got.0, "Chaldea Alert");
        assert_eq!(got.1, "high");
        assert_eq!(got.2, "Bearer tk_secret");
        assert_eq!(got.3, "glm53f exited (137)");
        server.abort();
    }
}
