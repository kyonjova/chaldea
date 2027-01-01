//! Environment configuration loading, URL normalization, and credential separation
//! validation for `chaldea-gateway`.

use std::fmt;
use std::net::IpAddr;
use std::path::PathBuf;

use http::uri::{Authority, Scheme, Uri};

pub const DEFAULT_BIND: &str = "0.0.0.0";
pub const DEFAULT_PORT: u16 = 3001;
pub const DEFAULT_MAX_BODY_BYTES: usize = 33_554_432; // 32 MiB
pub const DEFAULT_MAX_BUFFERED_BODY_BYTES: usize = 268_435_456; // 256 MiB
pub const MIN_MAX_BUFFERED_BODY_BYTES: usize = 1_048_576; // 1 MiB
pub const DEFAULT_MAX_CONNECTIONS: usize = 512;
pub const MIN_MAX_CONNECTIONS: usize = 1;
pub const MAX_MAX_CONNECTIONS: usize = 65_536;
pub const DEFAULT_REQUEST_RETENTION_DAYS: u32 = 30;
pub const DEFAULT_USAGE_RETENTION_DAYS: u32 = 365;
pub const MAX_USAGE_RETENTION_DAYS: u32 = 3650;
pub const DEFAULT_SHUTDOWN_GRACE_SECS: u64 = 25;
pub const MIN_SHUTDOWN_GRACE_SECS: u64 = 1;
pub const MAX_SHUTDOWN_GRACE_SECS: u64 = 300;

/// Validate `CHALDEA_GATEWAY_MODEL_PREFIX` so every catalog-advertised model ID can
/// safely round-trip through `rewrite_model_path_id` without substring collisions.
///
/// Rules:
/// - Empty string is allowed (disables model prefixing).
/// - Must consist solely of printable ASCII (`0x20..=0x7E`) excluding backslash (`\`).
/// - Must not start with `/`, contain empty internal segments (`//`), or contain `.`/`..` segments.
/// - Every non-empty prefix must end with a single `/` (for example `spark/`).
pub fn validate_model_prefix(prefix: &str) -> Result<(), String> {
    if prefix.is_empty() {
        return Ok(());
    }
    if prefix
        .bytes()
        .any(|b| !(0x20..=0x7E).contains(&b) || b == b'\\')
    {
        return Err(
            "model prefix must contain only printable ASCII characters and no backslashes"
                .to_owned(),
        );
    }
    if prefix.starts_with('/') {
        return Err("model prefix must not start with '/'".to_owned());
    }
    let Some(body) = prefix.strip_suffix('/') else {
        return Err(
            "model prefix must end with '/' (for example 'spark/') to prevent substring collisions with bare model names"
                .to_owned(),
        );
    };
    if body.is_empty() || body.ends_with('/') {
        return Err("model prefix must not be '/' or contain multiple trailing slashes".to_owned());
    }
    for seg in body.split('/') {
        if seg.is_empty() {
            return Err("model prefix must not contain empty path segments ('//')".to_owned());
        }
        if seg == "." || seg == ".." {
            return Err("model prefix must not contain '.' or '..' path segments".to_owned());
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    MissingEnv(&'static str),
    InvalidEnv { key: &'static str, message: String },
    CredentialSeparation,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingEnv(key) => write!(f, "missing required environment variable {key}"),
            Self::InvalidEnv { key, message } => {
                write!(f, "invalid environment variable {key}: {message}")
            }
            Self::CredentialSeparation => write!(
                f,
                "UPLINK_INFERENCE_KEY must not match UPLINK_API_KEY (inference and control credentials must stay separate)"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Source of an optional custom CA PEM bundle for upstream HTTPS connections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaCertSource {
    /// Explicitly configured via `CHALDEA_GATEWAY_CA_CERT`; missing or invalid files fail closed.
    Explicit(PathBuf),
    /// Inherited from `NODE_EXTRA_CA_CERTS`; `NotFound` logs a warning and continues with `webpki-roots`,
    /// whereas an existing unreadable or invalid PEM fails closed.
    NodeFallback(PathBuf),
}

/// Normalized upstream Uplink inference base URL (`http://` or `https://`), with trailing `/`
/// and trailing `/v1` stripped while preserving any reverse-proxy subpath before `/v1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamBaseUrl {
    pub scheme: Scheme,
    pub authority: Authority,
    /// Empty string or path starting with `/` and never ending with `/`.
    pub base_path: String,
    pub normalized: String,
}

impl UpstreamBaseUrl {
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ConfigError::MissingEnv("UPLINK_INFERENCE_URL"));
        }
        let uri: Uri = trimmed.parse().map_err(|err| ConfigError::InvalidEnv {
            key: "UPLINK_INFERENCE_URL",
            message: format!("invalid URI: {err}"),
        })?;
        let scheme = uri
            .scheme()
            .cloned()
            .ok_or_else(|| ConfigError::InvalidEnv {
                key: "UPLINK_INFERENCE_URL",
                message: "URL must include an http:// or https:// scheme".to_owned(),
            })?;
        if scheme != Scheme::HTTP && scheme != Scheme::HTTPS {
            return Err(ConfigError::InvalidEnv {
                key: "UPLINK_INFERENCE_URL",
                message: format!("unsupported scheme '{scheme}'; expected http or https"),
            });
        }
        let authority = uri
            .authority()
            .cloned()
            .ok_or_else(|| ConfigError::InvalidEnv {
                key: "UPLINK_INFERENCE_URL",
                message: "URL must include a host".to_owned(),
            })?;
        if authority.as_str().contains('@') {
            return Err(ConfigError::InvalidEnv {
                key: "UPLINK_INFERENCE_URL",
                message:
                    "base URL must not contain userinfo credentials; configure UPLINK_INFERENCE_KEY instead"
                        .to_owned(),
            });
        }
        if uri.query().is_some() {
            return Err(ConfigError::InvalidEnv {
                key: "UPLINK_INFERENCE_URL",
                message: "base URL must not contain a query string".to_owned(),
            });
        }

        let mut path = uri.path().trim_end_matches('/');
        if let Some(prefix) = path.strip_suffix("/v1") {
            path = prefix.trim_end_matches('/');
        }
        let base_path = if path.is_empty() {
            String::new()
        } else if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("/{path}")
        };
        let normalized = format!("{scheme}://{authority}{base_path}");

        Ok(Self {
            scheme,
            authority,
            base_path,
            normalized,
        })
    }

    /// Build a full upstream `Uri` by joining `base_path` with `path_and_query`.
    pub fn join(&self, path_and_query: &str) -> Result<Uri, http::Error> {
        let suffix = if path_and_query.starts_with('/') {
            path_and_query
        } else {
            // Preserve valid path construction even if caller omitted leading slash.
            return Uri::builder()
                .scheme(self.scheme.clone())
                .authority(self.authority.clone())
                .path_and_query(format!("{}/{path_and_query}", self.base_path))
                .build();
        };
        let combined = if self.base_path.is_empty() {
            suffix.to_owned()
        } else {
            format!("{}{suffix}", self.base_path)
        };
        Uri::builder()
            .scheme(self.scheme.clone())
            .authority(self.authority.clone())
            .path_and_query(combined)
            .build()
    }
}

/// Validated runtime configuration for `chaldea-gateway serve`.
#[derive(Clone)]
pub struct GatewayConfig {
    pub data_dir: PathBuf,
    pub bind: String,
    pub port: u16,
    pub uplink_inference_url: UpstreamBaseUrl,
    pub uplink_inference_key: String,
    pub metrics_token: Option<String>,
    pub model_prefix: String,
    pub max_body_bytes: usize,
    pub max_buffered_body_bytes: usize,
    pub max_connections: usize,
    pub request_retention_days: u32,
    pub usage_retention_days: u32,
    pub shutdown_grace_secs: u64,
    pub admin_token: String,
    pub ca_cert: Option<CaCertSource>,
}

impl fmt::Debug for GatewayConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatewayConfig")
            .field("data_dir", &self.data_dir)
            .field("bind", &self.bind)
            .field("port", &self.port)
            .field(
                "uplink_inference_url",
                &self.uplink_inference_url.normalized,
            )
            .field("uplink_inference_key", &"[REDACTED]")
            .field(
                "metrics_token",
                &self.metrics_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("model_prefix", &self.model_prefix)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("max_buffered_body_bytes", &self.max_buffered_body_bytes)
            .field("max_connections", &self.max_connections)
            .field("request_retention_days", &self.request_retention_days)
            .field("usage_retention_days", &self.usage_retention_days)
            .field("shutdown_grace_secs", &self.shutdown_grace_secs)
            .field("admin_token", &"[REDACTED]")
            .field("ca_cert", &self.ca_cert)
            .finish()
    }
}

fn lookup_trimmed<F>(
    get: &F,
    primary: &'static str,
    fallback: Option<&'static str>,
) -> Option<(&'static str, String)>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(v) = get(primary) {
        let t = v.trim();
        if !t.is_empty() {
            return Some((primary, t.to_owned()));
        }
    }
    if let Some(fb) = fallback
        && let Some(v) = get(fb)
    {
        let t = v.trim();
        if !t.is_empty() {
            return Some((fb, t.to_owned()));
        }
    }
    None
}

impl GatewayConfig {
    /// Load configuration from the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_env_lookup(|k| std::env::var(k).ok())
    }

    /// Load configuration from a caller-provided key lookup (used for deterministic tests).
    pub fn from_env_lookup<F>(get: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let data_dir = lookup_trimmed(&get, "CHALDEA_GATEWAY_DATA_DIR", Some("AURORA_DATA_DIR"))
            .map(|(_, v)| PathBuf::from(v))
            .ok_or(ConfigError::MissingEnv("CHALDEA_GATEWAY_DATA_DIR"))?;

        let bind = lookup_trimmed(&get, "CHALDEA_GATEWAY_BIND", Some("AURORA_INFERENCE_BIND"))
            .map(|(_, v)| v)
            .unwrap_or_else(|| DEFAULT_BIND.to_owned());
        if bind.parse::<IpAddr>().is_err() && bind != "localhost" {
            return Err(ConfigError::InvalidEnv {
                key: "CHALDEA_GATEWAY_BIND",
                message: format!("expected an IP address or 'localhost', got '{bind}'"),
            });
        }

        let port = match lookup_trimmed(&get, "CHALDEA_GATEWAY_PORT", Some("AURORA_INFERENCE_PORT"))
        {
            Some((key, val)) => val.parse::<u16>().map_err(|err| ConfigError::InvalidEnv {
                key,
                message: format!("invalid port '{val}': {err}"),
            })?,
            None => DEFAULT_PORT,
        };

        let raw_url = lookup_trimmed(&get, "UPLINK_INFERENCE_URL", None)
            .map(|(_, v)| v)
            .ok_or(ConfigError::MissingEnv("UPLINK_INFERENCE_URL"))?;
        let uplink_inference_url = UpstreamBaseUrl::parse(&raw_url)?;

        let uplink_inference_key = lookup_trimmed(&get, "UPLINK_INFERENCE_KEY", None)
            .map(|(_, v)| v)
            .ok_or(ConfigError::MissingEnv("UPLINK_INFERENCE_KEY"))?;

        if http::HeaderValue::from_str(&format!("Bearer {uplink_inference_key}")).is_err() {
            return Err(ConfigError::InvalidEnv {
                key: "UPLINK_INFERENCE_KEY",
                message: "must contain only valid HTTP header value bytes".to_owned(),
            });
        }

        if let Some((_, api_key)) = lookup_trimmed(&get, "UPLINK_API_KEY", None)
            && uplink_inference_key == api_key
        {
            return Err(ConfigError::CredentialSeparation);
        }

        let admin_token = lookup_trimmed(&get, "CHALDEA_GATEWAY_ADMIN_TOKEN", None)
            .map(|(_, v)| v)
            .ok_or(ConfigError::MissingEnv("CHALDEA_GATEWAY_ADMIN_TOKEN"))?;

        let metrics_token = lookup_trimmed(
            &get,
            "CHALDEA_GATEWAY_METRICS_TOKEN",
            Some("AURORA_METRICS_TOKEN"),
        )
        .map(|(_, v)| v);

        let model_prefix = lookup_trimmed(
            &get,
            "CHALDEA_GATEWAY_MODEL_PREFIX",
            Some("AURORA_GATEWAY_MODEL_PREFIX"),
        )
        .map(|(_, v)| v)
        .unwrap_or_default();
        if let Err(message) = validate_model_prefix(&model_prefix) {
            return Err(ConfigError::InvalidEnv {
                key: "CHALDEA_GATEWAY_MODEL_PREFIX",
                message,
            });
        }

        let max_body_bytes = match lookup_trimmed(
            &get,
            "CHALDEA_GATEWAY_MAX_BODY_BYTES",
            Some("AURORA_GATEWAY_MAX_BODY_BYTES"),
        ) {
            Some((key, val)) => {
                let parsed = val
                    .parse::<usize>()
                    .map_err(|err| ConfigError::InvalidEnv {
                        key,
                        message: format!("invalid byte limit '{val}': {err}"),
                    })?;
                if parsed == 0 {
                    return Err(ConfigError::InvalidEnv {
                        key,
                        message: "max body bytes must be greater than 0".to_owned(),
                    });
                }
                parsed
            }
            None => DEFAULT_MAX_BODY_BYTES,
        };

        let max_buffered_body_bytes = match lookup_trimmed(
            &get,
            "CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES",
            None,
        ) {
            Some((key, val)) => {
                let parsed = val
                    .parse::<usize>()
                    .map_err(|err| ConfigError::InvalidEnv {
                        key,
                        message: format!("invalid byte limit '{val}': {err}"),
                    })?;
                let min_required = MIN_MAX_BUFFERED_BODY_BYTES.max(max_body_bytes);
                if parsed < min_required {
                    return Err(ConfigError::InvalidEnv {
                        key,
                        message: format!(
                            "max buffered body bytes ({parsed}) must be at least {min_required} bytes (max of 1 MiB and max_body_bytes)"
                        ),
                    });
                }
                parsed
            }
            None => DEFAULT_MAX_BUFFERED_BODY_BYTES.max(max_body_bytes),
        };

        let max_connections = match lookup_trimmed(&get, "CHALDEA_GATEWAY_MAX_CONNECTIONS", None) {
            Some((key, val)) => {
                let parsed = val
                    .parse::<usize>()
                    .map_err(|err| ConfigError::InvalidEnv {
                        key,
                        message: format!("invalid connection limit '{val}': {err}"),
                    })?;
                if !(MIN_MAX_CONNECTIONS..=MAX_MAX_CONNECTIONS).contains(&parsed) {
                    return Err(ConfigError::InvalidEnv {
                        key,
                        message: format!(
                            "max connections ({parsed}) must be in {MIN_MAX_CONNECTIONS}..={MAX_MAX_CONNECTIONS}"
                        ),
                    });
                }
                parsed
            }
            None => DEFAULT_MAX_CONNECTIONS,
        };

        let request_retention_days = match lookup_trimmed(
            &get,
            "CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS",
            Some("AURORA_GATEWAY_REQUEST_RETENTION_DAYS"),
        ) {
            Some((key, val)) => val.parse::<u32>().map_err(|err| ConfigError::InvalidEnv {
                key,
                message: format!("invalid retention days '{val}': {err}"),
            })?,
            None => DEFAULT_REQUEST_RETENTION_DAYS,
        };

        let usage_retention_days = match lookup_trimmed(
            &get,
            "CHALDEA_GATEWAY_USAGE_RETENTION_DAYS",
            None,
        ) {
            Some((key, val)) => {
                let parsed = val.parse::<u32>().map_err(|err| ConfigError::InvalidEnv {
                    key,
                    message: format!("invalid usage retention days '{val}': {err}"),
                })?;
                if parsed > MAX_USAGE_RETENTION_DAYS {
                    return Err(ConfigError::InvalidEnv {
                        key,
                        message: format!(
                            "usage retention days ({parsed}) must be in 0..={MAX_USAGE_RETENTION_DAYS}"
                        ),
                    });
                }
                parsed
            }
            None => DEFAULT_USAGE_RETENTION_DAYS,
        };

        let shutdown_grace_secs = match lookup_trimmed(
            &get,
            "CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS",
            None,
        ) {
            Some((key, val)) => {
                let parsed = val.parse::<u64>().map_err(|err| ConfigError::InvalidEnv {
                    key,
                    message: format!("invalid grace duration '{val}': {err}"),
                })?;
                if !(MIN_SHUTDOWN_GRACE_SECS..=MAX_SHUTDOWN_GRACE_SECS).contains(&parsed) {
                    return Err(ConfigError::InvalidEnv {
                        key,
                        message: format!(
                            "shutdown grace seconds ({parsed}) must be in {MIN_SHUTDOWN_GRACE_SECS}..={MAX_SHUTDOWN_GRACE_SECS}"
                        ),
                    });
                }
                parsed
            }
            None => DEFAULT_SHUTDOWN_GRACE_SECS,
        };

        let ca_cert = if let Some((_, path)) = lookup_trimmed(&get, "CHALDEA_GATEWAY_CA_CERT", None)
        {
            Some(CaCertSource::Explicit(PathBuf::from(path)))
        } else {
            lookup_trimmed(&get, "NODE_EXTRA_CA_CERTS", None)
                .map(|(_, path)| CaCertSource::NodeFallback(PathBuf::from(path)))
        };

        Ok(Self {
            data_dir,
            bind,
            port,
            uplink_inference_url,
            uplink_inference_key,
            metrics_token,
            model_prefix,
            max_body_bytes,
            max_buffered_body_bytes,
            max_connections,
            request_retention_days,
            usage_retention_days,
            shutdown_grace_secs,
            admin_token,
            ca_cert,
        })
    }

    pub fn listen_addr_string(&self) -> String {
        if self.bind.contains(':') {
            format!("[{}]:{}", self.bind, self.port)
        } else {
            format!("{}:{}", self.bind, self.port)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn base_env() -> HashMap<&'static str, &'static str> {
        HashMap::from([
            ("CHALDEA_GATEWAY_DATA_DIR", "/tmp/gw-data"),
            ("UPLINK_INFERENCE_URL", "http://192.0.2.10:7979/v1"),
            ("UPLINK_INFERENCE_KEY", "sk-inf-secret"),
            ("UPLINK_API_KEY", "sk-ctrl-secret"),
            ("CHALDEA_GATEWAY_ADMIN_TOKEN", "admin-secret-token"),
        ])
    }

    fn load(map: &HashMap<&str, &str>) -> Result<GatewayConfig, ConfigError> {
        GatewayConfig::from_env_lookup(|k| map.get(k).map(|v| (*v).to_owned()))
    }

    #[test]
    fn normalizes_upstream_url_stripping_trailing_slash_and_v1_preserving_subpath() {
        assert_eq!(
            UpstreamBaseUrl::parse("  http://192.0.2.10:7979/v1  ")
                .unwrap()
                .normalized,
            "http://192.0.2.10:7979"
        );
        assert_eq!(
            UpstreamBaseUrl::parse("http://192.0.2.10:7979/v1/")
                .unwrap()
                .normalized,
            "http://192.0.2.10:7979"
        );
        assert_eq!(
            UpstreamBaseUrl::parse("https://198.51.100.5:7979/proxy/v1/")
                .unwrap()
                .normalized,
            "https://198.51.100.5:7979/proxy"
        );
        assert_eq!(
            UpstreamBaseUrl::parse("https://198.51.100.5:7979/proxy/custom-v1/")
                .unwrap()
                .normalized,
            "https://198.51.100.5:7979/proxy/custom-v1"
        );

        let base = UpstreamBaseUrl::parse("https://198.51.100.5:7979/cluster/v1").unwrap();
        assert_eq!(
            base.join("/v1/chat/completions").unwrap().to_string(),
            "https://198.51.100.5:7979/cluster/v1/chat/completions"
        );
        assert_eq!(
            base.join("/tokenize").unwrap().to_string(),
            "https://198.51.100.5:7979/cluster/tokenize"
        );
    }

    #[test]
    fn fails_closed_on_missing_credentials_or_key_reuse() {
        let mut env = base_env();
        env.remove("UPLINK_INFERENCE_KEY");
        assert_eq!(
            load(&env).unwrap_err(),
            ConfigError::MissingEnv("UPLINK_INFERENCE_KEY")
        );

        let mut env2 = base_env();
        env2.insert("UPLINK_INFERENCE_KEY", "  same-key  ");
        env2.insert("UPLINK_API_KEY", "same-key\n");
        assert_eq!(load(&env2).unwrap_err(), ConfigError::CredentialSeparation);

        let mut env3 = base_env();
        env3.remove("UPLINK_INFERENCE_URL");
        assert_eq!(
            load(&env3).unwrap_err(),
            ConfigError::MissingEnv("UPLINK_INFERENCE_URL")
        );

        for bad_key in ["sk-bad\r\ninjected", "sk-bad\x00nul", "sk-bad\x7fdel"] {
            let mut env_bad = base_env();
            env_bad.insert("UPLINK_INFERENCE_KEY", bad_key);
            assert!(
                matches!(
                    load(&env_bad),
                    Err(ConfigError::InvalidEnv {
                        key: "UPLINK_INFERENCE_KEY",
                        ..
                    })
                ),
                "expected invalid header key to fail closed for {bad_key:?}"
            );
        }
    }

    #[test]
    fn supports_aurora_fallbacks_ca_precedence_and_redacts_debug() {
        let env = HashMap::from([
            ("AURORA_DATA_DIR", "/tmp/aurora-data"),
            ("AURORA_INFERENCE_BIND", "127.0.0.1"),
            ("AURORA_INFERENCE_PORT", "3101"),
            ("AURORA_METRICS_TOKEN", "  metrics-tok "),
            ("AURORA_GATEWAY_MODEL_PREFIX", "spark/"),
            ("AURORA_GATEWAY_MAX_BODY_BYTES", "1048576"),
            ("AURORA_GATEWAY_REQUEST_RETENTION_DAYS", "14"),
            ("NODE_EXTRA_CA_CERTS", "/etc/ssl/node-ca.pem"),
            ("UPLINK_INFERENCE_URL", " http://192.0.2.20:7979/ "),
            ("UPLINK_INFERENCE_KEY", " inf-key "),
            ("CHALDEA_GATEWAY_ADMIN_TOKEN", " adm-tok "),
        ]);
        let cfg = load(&env).expect("valid fallback config");
        assert_eq!(cfg.data_dir, PathBuf::from("/tmp/aurora-data"));
        assert_eq!(cfg.bind, "127.0.0.1");
        assert_eq!(cfg.port, 3101);
        assert_eq!(cfg.metrics_token.as_deref(), Some("metrics-tok"));
        assert_eq!(cfg.model_prefix, "spark/");
        assert_eq!(cfg.max_body_bytes, 1_048_576);
        assert_eq!(cfg.max_buffered_body_bytes, DEFAULT_MAX_BUFFERED_BODY_BYTES);
        assert_eq!(cfg.request_retention_days, 14);
        assert_eq!(cfg.shutdown_grace_secs, DEFAULT_SHUTDOWN_GRACE_SECS);
        assert_eq!(
            cfg.ca_cert,
            Some(CaCertSource::NodeFallback(PathBuf::from(
                "/etc/ssl/node-ca.pem"
            )))
        );

        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("inf-key"));
        assert!(!dbg.contains("metrics-tok"));
        assert!(!dbg.contains("adm-tok"));

        let mut env_explicit = env.clone();
        env_explicit.insert("CHALDEA_GATEWAY_CA_CERT", "/etc/ssl/explicit-ca.pem");
        let cfg2 = load(&env_explicit).unwrap();
        assert_eq!(
            cfg2.ca_cert,
            Some(CaCertSource::Explicit(PathBuf::from(
                "/etc/ssl/explicit-ca.pem"
            )))
        );
    }

    #[test]
    fn rejects_upstream_url_userinfo_without_leaking_credentials() {
        for raw in [
            "http://user:supersecret@192.0.2.10:7979/v1",
            "https://tokenonly@198.51.100.5:7979",
            "http://@192.0.2.10:7979",
        ] {
            let err = UpstreamBaseUrl::parse(raw).expect_err("must reject URL userinfo");
            assert!(matches!(
                err,
                ConfigError::InvalidEnv {
                    key: "UPLINK_INFERENCE_URL",
                    ..
                }
            ));
            let msg = err.to_string();
            assert!(!msg.contains("supersecret"), "error must not leak password");
            assert!(!msg.contains("tokenonly"), "error must not leak userinfo");
        }
    }

    #[test]
    fn validates_model_prefix_and_round_trips_catalog_to_retrieve_path() {
        use crate::prefix::{apply_model_prefix, percent_encode_unreserved, rewrite_model_path_id};

        for valid in ["", "spark/", "org/spark/", "team-1.prod/v2/"] {
            let mut env = base_env();
            env.insert("CHALDEA_GATEWAY_MODEL_PREFIX", valid);
            let cfg = load(&env).expect("valid model prefix must load");
            assert_eq!(cfg.model_prefix, valid);

            for model_id in ["Qwen/Qwen3-32B", "sparkle-7b"] {
                let published = apply_model_prefix(model_id, &cfg.model_prefix);
                let encoded = percent_encode_unreserved(&published);
                let rw = rewrite_model_path_id(&encoded, &cfg.model_prefix)
                    .expect("published catalog model ID must round-trip through model retrieve");
                assert_eq!(rw.stripped_model, model_id);
                assert_eq!(rw.client_sent_prefix, !valid.is_empty());
            }
        }

        for invalid in [
            "spark",
            "org/spark",
            "/",
            "/spark/",
            "spark//",
            "a//b/",
            ".",
            "..",
            "../spark/",
            "./spark/",
            "spark/../",
            "spark/./",
            "spark\\evil/",
            "spark\x00/",
            "spark\n/",
            "spark\x7f/",
            "spärk/",
        ] {
            let mut env = base_env();
            env.insert("CHALDEA_GATEWAY_MODEL_PREFIX", invalid);
            let err = load(&env).expect_err(&format!("must reject invalid prefix {invalid:?}"));
            assert!(
                matches!(
                    err,
                    ConfigError::InvalidEnv {
                        key: "CHALDEA_GATEWAY_MODEL_PREFIX",
                        ..
                    }
                ),
                "unexpected error for {invalid:?}: {err:?}"
            );
        }
    }

    #[test]
    fn validates_max_connections_and_shutdown_grace_bounds() {
        let env = base_env();
        let cfg = load(&env).unwrap();
        assert_eq!(cfg.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(cfg.shutdown_grace_secs, DEFAULT_SHUTDOWN_GRACE_SECS);

        for valid_conn in ["1", "512", "65536"] {
            let mut e = base_env();
            e.insert("CHALDEA_GATEWAY_MAX_CONNECTIONS", valid_conn);
            assert_eq!(
                load(&e).unwrap().max_connections,
                valid_conn.parse::<usize>().unwrap()
            );
        }
        for invalid_conn in ["0", "65537", "abc"] {
            let mut e = base_env();
            e.insert("CHALDEA_GATEWAY_MAX_CONNECTIONS", invalid_conn);
            assert!(matches!(
                load(&e),
                Err(ConfigError::InvalidEnv {
                    key: "CHALDEA_GATEWAY_MAX_CONNECTIONS",
                    ..
                })
            ));
        }

        for valid_grace in ["1", "25", "300"] {
            let mut e = base_env();
            e.insert("CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS", valid_grace);
            assert_eq!(
                load(&e).unwrap().shutdown_grace_secs,
                valid_grace.parse::<u64>().unwrap()
            );
        }
        for invalid_grace in ["0", "301", "9999"] {
            let mut e = base_env();
            e.insert("CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS", invalid_grace);
            assert!(matches!(
                load(&e),
                Err(ConfigError::InvalidEnv {
                    key: "CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS",
                    ..
                })
            ));
        }
    }

    #[test]
    fn validates_max_buffered_body_bytes() {
        // Default is 256 MiB.
        let env = base_env();
        let cfg = load(&env).unwrap();
        assert_eq!(cfg.max_buffered_body_bytes, DEFAULT_MAX_BUFFERED_BODY_BYTES);

        // Explicit valid value >= max(1 MiB, max_body_bytes).
        let mut ok_env = base_env();
        ok_env.insert("CHALDEA_GATEWAY_MAX_BODY_BYTES", "2097152");
        ok_env.insert("CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES", "8388608");
        let cfg_ok = load(&ok_env).unwrap();
        assert_eq!(cfg_ok.max_buffered_body_bytes, 8_388_608);

        // Below 1 MiB fails closed even if max_body_bytes is small.
        let mut small_env = base_env();
        small_env.insert("CHALDEA_GATEWAY_MAX_BODY_BYTES", "65536");
        small_env.insert("CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES", "524288");
        assert!(matches!(
            load(&small_env),
            Err(ConfigError::InvalidEnv {
                key: "CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES",
                ..
            })
        ));

        // Below max_body_bytes fails closed.
        let mut under_env = base_env();
        under_env.insert("CHALDEA_GATEWAY_MAX_BODY_BYTES", "33554432");
        under_env.insert("CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES", "16777216");
        assert!(matches!(
            load(&under_env),
            Err(ConfigError::InvalidEnv {
                key: "CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES",
                ..
            })
        ));
    }

    #[test]
    fn validates_usage_retention_days_bounds() {
        let cfg = load(&base_env()).unwrap();
        assert_eq!(cfg.usage_retention_days, DEFAULT_USAGE_RETENTION_DAYS);

        for (raw, expected) in [("0", 0u32), ("1", 1), ("365", 365), ("3650", 3650)] {
            let mut env = base_env();
            env.insert("CHALDEA_GATEWAY_USAGE_RETENTION_DAYS", raw);
            assert_eq!(load(&env).unwrap().usage_retention_days, expected);
        }

        for invalid in ["3651", "99999", "-1", "abc"] {
            let mut env = base_env();
            env.insert("CHALDEA_GATEWAY_USAGE_RETENTION_DAYS", invalid);
            assert!(
                matches!(
                    load(&env),
                    Err(ConfigError::InvalidEnv {
                        key: "CHALDEA_GATEWAY_USAGE_RETENTION_DAYS",
                        ..
                    })
                ),
                "expected invalid usage retention days for {invalid:?}"
            );
        }
    }
}
