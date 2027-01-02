//! Pooled HTTP/1.1 and HTTP/2 (`h2` / `h2c`) upstream clients to Uplink `:7979`
//! using `rustls` (`ring` + `webpki-roots`) with optional custom PEM CA loading.

use std::fmt;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use http::{HeaderValue, Uri};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::{Error as PemError, PemObject};

use crate::config::{CaCertSource, GatewayConfig, UpstreamBaseUrl};

/// Minimum response-header wait on Pool #1 so cold Uplink hotswaps (up to 1800s) never drop.
pub const UPSTREAM_HTTP1_HEADER_TIMEOUT: Duration = Duration::from_secs(1860);
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const UPSTREAM_HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub enum UpstreamInitError {
    TlsConfig(String),
    CaCert { path: String, message: String },
    InvalidAuthHeader,
}

impl fmt::Display for UpstreamInitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TlsConfig(msg) => write!(f, "failed to configure upstream TLS: {msg}"),
            Self::CaCert { path, message } => {
                write!(
                    f,
                    "failed to load upstream CA certificate '{path}': {message}"
                )
            }
            Self::InvalidAuthHeader => {
                write!(f, "UPLINK_INFERENCE_KEY contains invalid HTTP header bytes")
            }
        }
    }
}

impl std::error::Error for UpstreamInitError {}

#[allow(deprecated)]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn load_pem_certs_into_store(
    path: &Path,
    roots: &mut RootCertStore,
    ignore_not_found: bool,
) -> Result<(), UpstreamInitError> {
    let iter = match CertificateDer::pem_file_iter(path) {
        Ok(it) => it,
        Err(PemError::Io(err)) if ignore_not_found && err.kind() == io::ErrorKind::NotFound => {
            tracing::warn!(
                path = %path.display(),
                "NODE_EXTRA_CA_CERTS file not found; continuing with webpki-roots"
            );
            return Ok(());
        }
        Err(err) => {
            return Err(UpstreamInitError::CaCert {
                path: path.display().to_string(),
                message: err.to_string(),
            });
        }
    };

    let certs: Vec<CertificateDer<'static>> =
        iter.collect::<Result<Vec<_>, _>>()
            .map_err(|err| UpstreamInitError::CaCert {
                path: path.display().to_string(),
                message: format!("invalid PEM data: {err}"),
            })?;
    if certs.is_empty() {
        return Err(UpstreamInitError::CaCert {
            path: path.display().to_string(),
            message: "PEM file contains no certificates".to_owned(),
        });
    }
    let (added, _) = roots.add_parsable_certificates(certs);
    if added == 0 {
        return Err(UpstreamInitError::CaCert {
            path: path.display().to_string(),
            message: "PEM file contains no usable certificates".to_owned(),
        });
    }
    Ok(())
}

/// Build a `rustls::ClientConfig` with Mozilla roots + optional custom CA cert.
/// Leaves `alpn_protocols` EMPTY because `hyper-rustls` sets ALPN per pool and panics
/// if `alpn_protocols` is pre-populated.
pub fn build_tls_client_config(
    ca_cert: Option<&CaCertSource>,
) -> Result<ClientConfig, UpstreamInitError> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if let Some(source) = ca_cert {
        match source {
            CaCertSource::Explicit(path) => load_pem_certs_into_store(path, &mut roots, false)?,
            CaCertSource::NodeFallback(path) => load_pem_certs_into_store(path, &mut roots, true)?,
        }
    }

    let cfg = ClientConfig::builder_with_provider(ring_provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| UpstreamInitError::TlsConfig(e.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();

    debug_assert!(
        cfg.alpn_protocols.is_empty(),
        "alpn_protocols must remain empty before HttpsConnectorBuilder::with_tls_config"
    );
    Ok(cfg)
}

fn build_http_connector() -> HttpConnector {
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    http.set_nodelay(true);
    http.set_connect_timeout(Some(UPSTREAM_CONNECT_TIMEOUT));
    http
}

/// Dual pooled upstream clients targeting a single Uplink inference listener.
pub struct UpstreamClients {
    base_url: UpstreamBaseUrl,
    auth_header: HeaderValue,
    http1: Client<HttpsConnector<HttpConnector>, Body>,
    http2_grpc: Client<HttpsConnector<HttpConnector>, Body>,
}

impl fmt::Debug for UpstreamClients {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpstreamClients")
            .field("base_url", &self.base_url.normalized)
            .field("auth_header", &"[REDACTED]")
            .finish()
    }
}

impl UpstreamClients {
    pub fn new(config: &GatewayConfig) -> Result<Self, UpstreamInitError> {
        let auth_header = HeaderValue::from_str(&format!("Bearer {}", config.uplink_inference_key))
            .map_err(|_| UpstreamInitError::InvalidAuthHeader)?;
        let tls_cfg = build_tls_client_config(config.ca_cert.as_ref())?;

        let https_h1 = HttpsConnectorBuilder::new()
            .with_tls_config(tls_cfg.clone())
            .https_or_http()
            .enable_http1()
            .wrap_connector(build_http_connector());

        let http1 = Client::builder(TokioExecutor::new())
            .timer(TokioTimer::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(Duration::from_secs(90))
            .build(https_h1);

        let https_h2 = HttpsConnectorBuilder::new()
            .with_tls_config(tls_cfg)
            .https_or_http()
            .enable_http2()
            .wrap_connector(build_http_connector());

        let http2_grpc = Client::builder(TokioExecutor::new())
            .timer(TokioTimer::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(Duration::from_secs(90))
            .http2_only(true)
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(UPSTREAM_HTTP2_KEEPALIVE_INTERVAL)
            .http2_keep_alive_while_idle(true)
            .build(https_h2);

        Ok(Self {
            base_url: config.uplink_inference_url.clone(),
            auth_header,
            http1,
            http2_grpc,
        })
    }

    pub fn base_url(&self) -> &UpstreamBaseUrl {
        &self.base_url
    }

    pub fn auth_header(&self) -> HeaderValue {
        self.auth_header.clone()
    }

    pub fn http1(&self) -> &Client<HttpsConnector<HttpConnector>, Body> {
        &self.http1
    }

    pub fn http2_grpc(&self) -> &Client<HttpsConnector<HttpConnector>, Body> {
        &self.http2_grpc
    }

    pub fn build_uri(&self, path_and_query: &str) -> Result<Uri, http::Error> {
        self.base_url.join(path_and_query)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;

    #[test]
    fn ca_cert_fallback_policy_matches_contract() {
        let missing = PathBuf::from("/tmp/chaldea-gw-definitely-missing-ca.pem");

        // Explicit missing CA fails closed.
        let explicit_err =
            build_tls_client_config(Some(&CaCertSource::Explicit(missing.clone()))).unwrap_err();
        assert!(matches!(explicit_err, UpstreamInitError::CaCert { .. }));

        // NODE_EXTRA_CA_CERTS missing file logs warning and continues with webpki-roots.
        let fallback_ok =
            build_tls_client_config(Some(&CaCertSource::NodeFallback(missing))).unwrap();
        assert!(fallback_ok.alpn_protocols.is_empty());

        // Existing invalid PEM fails closed even under NodeFallback.
        let bad_pem =
            std::env::temp_dir().join(format!("chaldea-gw-bad-ca-{}.pem", std::process::id()));
        fs::write(&bad_pem, b"not a valid pem cert").unwrap();
        let bad_err = build_tls_client_config(Some(&CaCertSource::NodeFallback(bad_pem.clone())))
            .unwrap_err();
        let _ = fs::remove_file(&bad_pem);
        assert!(matches!(bad_err, UpstreamInitError::CaCert { .. }));
    }
}
