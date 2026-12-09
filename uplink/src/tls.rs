//! Native TLS support for Uplink (`tokio-rustls` + `ring`) and self-signed certificate
//! generation (`chaldea tls init` via `rcgen`).
//!
//! Server TLS is enabled by configuring `[tls]` (`cert` and `key`) in `uplink.toml`. Clients
//! (`chaldea top`, `chaldea uplink status`) verify against the Mozilla root bundle plus an
//! optional `--ca-cert` PEM trust anchor.

use std::fs;
use std::io::Write as _;
use std::net::SocketAddr;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::serve::Listener;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use rustls::crypto::ring::default_provider;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use sha2::{Digest, Sha256};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::server::TlsStream as ServerTlsStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::Failure;
use crate::config::TlsConfig;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Load PEM certificate chain and private key from `cfg` into a `TlsAcceptor`.
pub fn load_acceptor(cfg: &TlsConfig) -> Result<TlsAcceptor, Failure> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&cfg.cert)
        .map_err(|e| format!("cannot read TLS cert {}: {e}", cfg.cert.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("invalid TLS cert {}: {e}", cfg.cert.display()))?;
    if certs.is_empty() {
        return Err(format!("no certificates found in {}", cfg.cert.display()).into());
    }
    let key = PrivateKeyDer::from_pem_file(&cfg.key)
        .map_err(|e| format!("cannot read TLS key {}: {e}", cfg.key.display()))?;

    let mut server_cfg = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol config error: {e}"))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| format!("invalid TLS cert/key pair: {e}"))?;
    server_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(server_cfg)))
}

/// Build a `TlsConnector` trusting Mozilla roots plus an optional custom CA / self-signed PEM cert.
pub fn build_client_connector(ca_cert: Option<&Path>) -> Result<TlsConnector, Failure> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = ca_cert {
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(path)
            .map_err(|e| format!("cannot read CA cert {}: {e}", path.display()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("invalid CA cert {}: {e}", path.display()))?;
        if certs.is_empty() {
            return Err(format!("no certificates found in {}", path.display()).into());
        }
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            return Err(format!("no usable certificates in {}", path.display()).into());
        }
    }
    let mut client_cfg = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS client protocol error: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    client_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsConnector::from(Arc::new(client_cfg)))
}

/// An `axum::serve::Listener` that performs non-blocking concurrent TLS handshakes on accepted
/// TCP connections so a slow or non-TLS peer can never stall other clients.
pub struct TlsListener {
    local_addr: SocketAddr,
    rx: mpsc::Receiver<(ServerTlsStream<TcpStream>, SocketAddr)>,
    pump: tokio::task::JoinHandle<()>,
    shutdown_tx: Option<Arc<tokio::sync::watch::Sender<bool>>>,
}

const MAX_CONCURRENT_HANDSHAKES: usize = 64;

impl TlsListener {
    #[cfg(test)]
    pub fn new(tcp: TcpListener, acceptor: TlsAcceptor) -> std::io::Result<Self> {
        Self::new_with_shutdown(tcp, acceptor, None)
    }

    pub fn new_with_shutdown(
        tcp: TcpListener,
        acceptor: TlsAcceptor,
        shutdown_tx: Option<Arc<tokio::sync::watch::Sender<bool>>>,
    ) -> std::io::Result<Self> {
        let local_addr = tcp.local_addr()?;
        let (tx, rx) = mpsc::channel(64);
        let sem = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_HANDSHAKES));
        let pump = tokio::spawn(async move {
            loop {
                let Ok(permit) = sem.clone().acquire_owned().await else {
                    break;
                };
                let (stream, addr) = match tcp.accept().await {
                    Ok(pair) => pair,
                    Err(err) => {
                        drop(permit);
                        tracing::warn!(error = %err, "TCP accept error");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let acceptor = acceptor.clone();
                let tx = tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                        Ok(Ok(tls_stream)) => {
                            let _ = tokio::time::timeout(
                                HANDSHAKE_TIMEOUT,
                                tx.send((tls_stream, addr)),
                            )
                            .await;
                        }
                        Ok(Err(err)) => {
                            tracing::warn!(peer = %addr, error = %err, "TLS handshake failed");
                        }
                        Err(_) => {
                            tracing::warn!(peer = %addr, "TLS handshake timed out");
                        }
                    }
                });
            }
        });
        Ok(Self {
            local_addr,
            rx,
            pump,
            shutdown_tx,
        })
    }
}

impl Drop for TlsListener {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

impl Listener for TlsListener {
    type Io = ServerTlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.rx.recv().await {
            Some(pair) => pair,
            None => {
                // Trigger graceful shutdown if the accept pump ever terminates so the daemon
                // exits cleanly rather than hanging silently on a bound port (CR-9).
                tracing::error!("TLS accept pump closed unexpectedly; initiating shutdown");
                if let Some(tx) = &self.shutdown_tx {
                    let _ = tx.send(true);
                }
                std::future::pending().await
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

/// Result of `chaldea tls init`.
pub struct GeneratedCert {
    pub ca_path: PathBuf,
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub sans: Vec<String>,
    pub sha256_fingerprint: String,
}

/// Resolve the default CA trust anchor for a configured `[tls]` cert path: prefers sibling
/// `ca.pem` generated by `chaldea tls init`, falling back to `cert_path` itself.
pub fn default_ca_for(cert_path: &Path) -> PathBuf {
    let sibling = cert_path.with_file_name("ca.pem");
    if sibling.is_file() {
        sibling
    } else {
        cert_path.to_path_buf()
    }
}

/// Generate a local CA (`ca.pem`, ephemeral CA key discarded) and a CA-signed server leaf
/// certificate (`cert.pem`) + private key (`key.pem`, mode `0600`) in `<config_dir>/tls/`.
///
/// Always includes `localhost`, `127.0.0.1`, `::1`, the local short hostname, and any explicit
/// `extra_sans` (IP addresses or DNS names). Keeping `ca.pem` (`CA:TRUE`) distinct from the leaf
/// `cert.pem` (`CA:FALSE`, `serverAuth`) ensures strict validators (`rustls-webpki`, Node.js
/// `NODE_EXTRA_CA_CERTS`, `curl --cacert`) all accept it cleanly.
pub fn generate_self_signed(
    config_dir: &Path,
    extra_sans: &[String],
    days: u32,
    force: bool,
) -> Result<GeneratedCert, Failure> {
    let tls_dir = config_dir.join("tls");
    let ca_path = tls_dir.join("ca.pem");
    let cert_path = tls_dir.join("cert.pem");
    let key_path = tls_dir.join("key.pem");
    if !force && (ca_path.exists() || cert_path.exists() || key_path.exists()) {
        return Err(format!(
            "TLS files already exist in {}; pass --force to overwrite",
            tls_dir.display()
        )
        .into());
    }

    let mut sans: Vec<String> = Vec::new();
    let mut push_san = |raw: &str| {
        let s = raw.trim();
        if !s.is_empty() && !sans.iter().any(|x| x.eq_ignore_ascii_case(s)) {
            sans.push(s.to_owned());
        }
    };
    push_san("localhost");
    push_san("127.0.0.1");
    push_san("::1");
    let local_host = crate::sys::hostname_short();
    push_san(&local_host);
    for san in extra_sans {
        push_san(san);
    }

    if days == 0 || days > 36_500 {
        return Err("certificate validity --days must be between 1 and 36500".into());
    }
    let now_sys = std::time::SystemTime::now();
    let not_before = (now_sys - Duration::from_secs(3600)).into();
    let not_after = (now_sys + Duration::from_secs(u64::from(days) * 86_400)).into();

    // 1. Ephemeral local CA (private key discarded immediately after signing the leaf cert).
    let mut ca_params = CertificateParams::default();
    ca_params.distinguished_name.push(
        DnType::CommonName,
        format!("chaldea-local-ca ({local_host})"),
    );
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params.not_before = not_before;
    ca_params.not_after = not_after;
    let ca_key = KeyPair::generate().map_err(|e| format!("cannot generate CA key: {e}"))?;
    let ca_cert = ca_params
        .self_signed(&ca_key)
        .map_err(|e| format!("cannot sign local CA: {e}"))?;
    let issuer = Issuer::from_params(&ca_params, &ca_key);

    // 2. Server leaf certificate (CA:FALSE, ServerAuth + requested SANs).
    let mut leaf_params = CertificateParams::new(sans.clone())
        .map_err(|e| format!("invalid SAN in {sans:?}: {e}"))?;
    leaf_params
        .distinguished_name
        .push(DnType::CommonName, format!("chaldea-uplink ({local_host})"));
    leaf_params.is_ca = IsCa::NoCa;
    leaf_params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    leaf_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    leaf_params.not_before = not_before;
    leaf_params.not_after = not_after;

    let leaf_key = KeyPair::generate().map_err(|e| format!("cannot generate TLS key: {e}"))?;
    let leaf_cert = leaf_params
        .signed_by(&leaf_key, &issuer)
        .map_err(|e| format!("cannot sign TLS certificate: {e}"))?;

    let der = leaf_cert.der();
    let digest = Sha256::digest(der.as_ref());
    let sha256_fingerprint = digest
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<Vec<_>>()
        .join(":");

    let ca_pem = ca_cert.pem();
    let cert_pem = leaf_cert.pem();
    let key_pem = leaf_key.serialize_pem();

    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&tls_dir)?;
    fs::set_permissions(&tls_dir, fs::Permissions::from_mode(0o700))?;

    // Write key atomically with 0600 before replacing any existing key file.
    let tmp_key = tls_dir.join(format!(".key.pem.tmp.{}", std::process::id()));
    let _ = fs::remove_file(&tmp_key);
    {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_key)?;
        file.write_all(key_pem.as_bytes())?;
        file.sync_all()?;
    }
    fs::rename(&tmp_key, &key_path)?;
    fs::write(&ca_path, ca_pem.as_bytes())?;
    fs::set_permissions(&ca_path, fs::Permissions::from_mode(0o644))?;
    fs::write(&cert_path, cert_pem.as_bytes())?;
    fs::set_permissions(&cert_path, fs::Permissions::from_mode(0o644))?;

    Ok(GeneratedCert {
        ca_path,
        cert_path,
        key_path,
        sans,
        sha256_fingerprint,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{App, router};
    use crate::config::Config;
    use crate::flare::Flare;
    use crate::keys::Keys;
    use crate::tui::client::UplinkClient;

    #[tokio::test(flavor = "multi_thread")]
    async fn self_signed_cert_serves_https_and_enforces_ca_verification() {
        let dir = std::env::temp_dir().join(format!("chaldea-tls-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let generated = generate_self_signed(&dir, &["192.0.2.11".into()], 30, false).unwrap();
        assert!(generated.cert_path.is_file());
        assert!(generated.key_path.is_file());
        assert_eq!(
            fs::metadata(&generated.key_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert!(generated.sans.contains(&"127.0.0.1".to_owned()));
        assert!(generated.sans.contains(&"192.0.2.11".to_owned()));
        // Refuses overwrite without --force.
        assert!(generate_self_signed(&dir, &[], 30, false).is_err());

        let tls_cfg = TlsConfig {
            cert: generated.cert_path.clone(),
            key: generated.key_path.clone(),
        };
        let acceptor = load_acceptor(&tls_cfg).unwrap();

        let mut keys = Keys::open(&dir).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let config = Config {
            tls: Some(tls_cfg),
            ..Config::default()
        };
        let app = Arc::new(App::new(
            config,
            flare,
            Arc::new(crate::metrics::tests::recorded()),
            keys,
            Some("flare fake".into()),
            dir.join("state"),
        ));
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let tls_listener = TlsListener::new(tcp, acceptor).unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(tls_listener, router(app)).await;
        });

        let base = format!("https://{addr}");
        // Without the self-signed CA cert, verification must fail.
        let untrusted = UplinkClient::new(&base, secret.clone()).unwrap();
        assert!(untrusted.get_json("/api/health").await.is_err());

        // With the generated local CA as trust anchor, HTTPS + Bearer auth succeed.
        assert_eq!(default_ca_for(&generated.cert_path), generated.ca_path);
        let trusted = UplinkClient::new_with_ca(&base, secret, Some(generated.ca_path)).unwrap();
        let health = trusted.get_json("/api/health").await.unwrap();
        assert_eq!(health["status"], "ok");
        assert_eq!(health["tls"], true);

        let groups = trusted.get_json("/api/groups").await.unwrap();
        assert_eq!(groups["cluster"], "sparks");

        server.abort();
        let _ = fs::remove_dir_all(&dir);
    }
}
