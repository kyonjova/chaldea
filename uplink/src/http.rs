//! Shared async HTTP/HTTPS client layer for Uplink outbound requests.
//!
//! Centralizes outbound HTTP(S) transport over `reqwest` + `rustls` (reusing the `ring`
//! crypto provider and both WebPKI + host native roots) with:
//! - Strict redirect isolation: [`no_redirect_client`] disables redirects for authenticated
//!   webhooks, notifications, and local scrapes so custom secret headers cannot leak across
//!   hosts; [`redirect_client`] allows bounded GET redirects for public GitHub/HF/PyPI reads.
//! - Dedicated [`local_probe_client`] accepting self-signed certificates strictly for local
//!   auxiliary service health probes (`services.rs`), without weakening CA verification elsewhere.
//! - Hard response-size caps via [`read_bounded_bytes`] so oversized or hostile responses
//!   cannot OOM Uplink.
//! - Mandatory URL/secret redaction via [`format_reqwest_error`] (`err.without_url()` +
//!   `redact_secret_url`) so credentials, topic paths, and query tokens never enter logs or errors.

use std::sync::OnceLock;
use std::time::Duration;

use reqwest::Client;
use reqwest::redirect::Policy;

const USER_AGENT: &str = "chaldea-uplink";

fn install_crypto_provider() {
    // Keep `ring` as the default rustls 0.23 provider so Uplink builds stay free of
    // `aws-lc-sys` C/CMake toolchain dependencies on ARM64 Sparks and CI runners.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn build_client(policy: Policy, connect_timeout: Duration, accept_invalid_certs: bool) -> Client {
    install_crypto_provider();
    let mut builder = Client::builder()
        .user_agent(USER_AGENT)
        .redirect(policy)
        .connect_timeout(connect_timeout)
        .pool_idle_timeout(Duration::from_secs(30));
    if accept_invalid_certs {
        builder = builder.danger_accept_invalid_certs(true);
    }
    builder
        .build()
        .expect("failed to construct reqwest HTTP client")
}

/// Shared TLS-verifying client with redirects disabled.
///
/// Used for authenticated webhooks (`gateway.rs`), notifications (`notify.rs`), and local
/// HTTP endpoints (`prom.rs`, `comfy.rs`, `api.rs` ping) where following unexpected redirects
/// could leak headers or alter HTTP methods.
pub fn no_redirect_client() -> &'static Client {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    CLIENT.get_or_init(|| build_client(Policy::none(), Duration::from_secs(10), false))
}

/// Build a TLS-verifying non-redirecting client that resolves `host` to all `addrs` in order
/// while preserving `host` for HTTP `Host`, TLS SNI, and X.509 certificate hostname verification.
pub fn build_no_redirect_client_with_resolve_addrs(
    host: &str,
    addrs: &[std::net::SocketAddr],
) -> Result<Client, reqwest::Error> {
    install_crypto_provider();
    Client::builder()
        .user_agent(USER_AGENT)
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(30))
        .resolve_to_addrs(host, addrs)
        .build()
}

/// Test-only variant of [`build_no_redirect_client_with_resolve_addrs`] trusting an additional
/// DER root certificate so unit tests can verify multi-address failover, TLS SNI, and hostname
/// certificate validation end-to-end.
#[cfg(test)]
pub fn build_no_redirect_client_with_resolve_addrs_and_ca(
    host: &str,
    addrs: &[std::net::SocketAddr],
    ca_der: &[u8],
) -> Result<Client, reqwest::Error> {
    install_crypto_provider();
    let cert = reqwest::Certificate::from_der(ca_der)?;
    Client::builder()
        .user_agent(USER_AGENT)
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(30))
        .add_root_certificate(cert)
        .resolve_to_addrs(host, addrs)
        .build()
}

/// Shared TLS-verifying client with bounded redirects (`<= 5` hops).
///
/// Used for read-only public upstream fetches (`catalog.rs`, `tools.rs`). `reqwest`
/// automatically strips `Authorization` headers when following cross-host redirects.
pub fn redirect_client() -> &'static Client {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    CLIENT.get_or_init(|| build_client(Policy::limited(5), Duration::from_secs(10), false))
}

/// Shared non-redirecting client that accepts self-signed certificates.
///
/// Scoped **exclusively** to local auxiliary GPU service health probes (`services.rs`), which
/// commonly expose self-signed HTTPS on LAN/loopback addresses. Never sends credentials.
pub fn local_probe_client() -> &'static Client {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    CLIENT.get_or_init(|| build_client(Policy::none(), Duration::from_secs(2), true))
}

/// Validate that `url` uses `http://` or `https://` and return the trimmed slice.
pub fn ensure_http_url<'a>(url: &'a str, label: &str) -> Result<&'a str, String> {
    let trimmed = url.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Ok(trimmed)
    } else {
        Err(format!(
            "unsupported {label} scheme: {}",
            crate::gateway::redact_secret_url(trimmed)
        ))
    }
}

/// Format a `reqwest::Error` without ever leaking raw URL paths, userinfo, or query strings.
pub fn format_reqwest_error(url: &str, err: reqwest::Error) -> String {
    let redacted = crate::gateway::redact_secret_url(url);
    if err.is_timeout() {
        format!("request to {redacted} timed out")
    } else {
        // `without_url()` removes reqwest's embedded full URL before formatting.
        let clean = err.without_url();
        format!("request to {redacted} failed: {clean}")
    }
}

/// Read at most `max_bytes` from a `reqwest::Response`, returning `(bytes, truncated)`.
pub async fn read_bounded_bytes(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool), reqwest::Error> {
    let initial = resp
        .content_length()
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(0)
        .min(max_bytes)
        .min(64 * 1024);
    let mut out = Vec::with_capacity(initial);
    while let Some(chunk) = resp.chunk().await? {
        if out.len() + chunk.len() > max_bytes {
            let remaining = max_bytes.saturating_sub(out.len());
            out.extend_from_slice(&chunk[..remaining]);
            return Ok((out, true));
        }
        out.extend_from_slice(&chunk);
    }
    Ok((out, false))
}

/// Read a bounded UTF-8 response body. When `reject_truncated` is `true`, returns an error if
/// the response exceeded `max_bytes`.
pub async fn read_bounded_text(
    resp: reqwest::Response,
    url: &str,
    max_bytes: usize,
    reject_truncated: bool,
) -> Result<String, String> {
    let (bytes, truncated) = read_bounded_bytes(resp, max_bytes)
        .await
        .map_err(|e| format_reqwest_error(url, e))?;
    if truncated && reject_truncated {
        return Err(format!(
            "response from {} exceeded {max_bytes} byte limit",
            crate::gateway::redact_secret_url(url)
        ));
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn bounded_read_caps_oversized_response_and_redacts_errors() {
        // 1. Oversized response stops cleanly at max_bytes with truncated = true.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 512];
            let _ = sock.read(&mut req).await;
            let body = vec![b'A'; 64 * 1024];
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = sock.write_all(head.as_bytes()).await;
            let _ = sock.write_all(&body).await;
        });

        let url = format!("http://{addr}/big");
        let resp = no_redirect_client().get(&url).send().await.unwrap();
        let (bytes, truncated) = read_bounded_bytes(resp, 1024).await.unwrap();
        assert_eq!(bytes.len(), 1024);
        assert!(truncated);
        srv.abort();

        // 2. Error formatting never leaks userinfo, secret path, or query token.
        let secret_url = "http://user:hunter2@127.0.0.1:1/secret-topic-99?token=tok_xyz";
        let err = no_redirect_client()
            .get(secret_url)
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .unwrap_err();
        let msg = format_reqwest_error(secret_url, err);
        assert!(msg.contains("http://127.0.0.1:1/<redacted>"), "{msg}");
        assert!(!msg.contains("hunter2"), "{msg}");
        assert!(!msg.contains("secret-topic-99"), "{msg}");
        assert!(!msg.contains("tok_xyz"), "{msg}");
    }

    #[tokio::test]
    async fn redirect_policies_and_tls_verification_are_enforced() {
        // 1. no_redirect_client returns 302 directly; redirect_client follows to 200.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            for _ in 0..3 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.starts_with("GET /hop ") {
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://{addr}/final\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )
                        .await;
                }
            }
        });

        let hop_url = format!("http://{addr}/hop");
        let r_no = no_redirect_client().get(&hop_url).send().await.unwrap();
        assert_eq!(r_no.status(), reqwest::StatusCode::FOUND);

        let r_yes = redirect_client().get(&hop_url).send().await.unwrap();
        assert_eq!(r_yes.status(), reqwest::StatusCode::OK);
        let text = read_bounded_text(r_yes, &hop_url, 1024, true)
            .await
            .unwrap();
        assert_eq!(text, "ok");
        srv.abort();

        // 2. Self-signed HTTPS server: verified no_redirect_client rejects, local_probe_client accepts.
        let dir = std::env::temp_dir().join(format!("chaldea-http-tls-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let generated =
            crate::tls::generate_self_signed(&dir, &["127.0.0.1".into()], 30, true).unwrap();
        let acceptor = crate::tls::load_acceptor(&crate::config::TlsConfig {
            cert: generated.cert_path,
            key: generated.key_path,
        })
        .unwrap();
        let tls_tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tls_addr = tls_tcp.local_addr().unwrap();
        let tls_srv = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((tcp, _)) = tls_tcp.accept().await else {
                    break;
                };
                if let Ok(mut tls_stream) = acceptor.accept(tcp).await {
                    let mut buf = [0u8; 512];
                    let _ = tls_stream.read(&mut buf).await;
                    let _ = tls_stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\npong",
                        )
                        .await;
                }
            }
        });

        let https_url = format!("https://{tls_addr}/health");
        assert!(
            no_redirect_client()
                .get(&https_url)
                .timeout(Duration::from_secs(3))
                .send()
                .await
                .is_err(),
            "verified client must reject untrusted self-signed cert"
        );
        let probe_resp = local_probe_client()
            .get(&https_url)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .expect("local_probe_client should accept self-signed local service cert");
        assert_eq!(probe_resp.status(), reqwest::StatusCode::OK);
        let body = read_bounded_text(probe_resp, &https_url, 1024, true)
            .await
            .unwrap();
        assert_eq!(body, "pong");

        tls_srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn resolve_to_addrs_client_falls_back_past_dead_first_address() {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        use tokio_rustls::TlsAcceptor;

        install_crypto_provider();

        let ck = rcgen::generate_simple_self_signed(vec!["spark-0.example.test".to_owned()])
            .expect("generate self-signed cert");
        let ca_der = ck.cert.der().to_vec();
        let key_der = ck.signing_key.serialize_der();
        #[allow(deprecated)]
        let server_cfg = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(ca_der.clone())],
            PrivateKeyDer::from(PrivatePkcs8KeyDer::from(key_der)),
        )
        .unwrap();
        let acceptor = TlsAcceptor::from(std::sync::Arc::new(server_cfg));

        // Bind then drop a listener to guarantee an immediately refused dead first address.
        let dead_tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_tcp.local_addr().unwrap();
        drop(dead_tcp);

        let live_tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let live_addr = live_tcp.local_addr().unwrap();
        let tls_srv = tokio::spawn(async move {
            if let Ok((tcp, _)) = live_tcp.accept().await
                && let Ok(mut tls_stream) = acceptor.accept(tcp).await
            {
                let mut buf = [0u8; 512];
                let _ = tls_stream.read(&mut buf).await;
                let _ = tls_stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
                let _ = tls_stream.shutdown().await;
            }
        });

        let client = build_no_redirect_client_with_resolve_addrs_and_ca(
            "spark-0.example.test",
            &[dead_addr, live_addr],
            &ca_der,
        )
        .unwrap();
        let url = format!("https://spark-0.example.test:{}/metrics", live_addr.port());
        let resp = client
            .get(&url)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .expect("client must fail over past dead first address to live second address");
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let text = read_bounded_text(resp, &url, 1024, true).await.unwrap();
        assert_eq!(text, "ok");

        tls_srv.abort();
    }
}
