//! Structured logging (`tracing`) and bounded-cardinality self-metrics for Uplink (CR-12).
//!
//! Logs are emitted to `stderr` (which feeds `state_dir/uplink.log` when detached) in either
//! compact human-readable `text` format or newline-delimited `json`.
//!
//! Self-metrics are exposed over the authenticated `GET /api/self-metrics` endpoint in
//! Prometheus text exposition format (default) or JSON (`?format=json` / `Accept: application/json`).
//! Every label dimension is strictly bounded to compile-time enums, matched Axum route templates,
//! normalized HTTP methods, or configured hook/task names so arbitrary client input can never cause
//! unbounded memory growth.

use std::collections::BTreeMap;
use std::io::IsTerminal;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use axum::http::Method;
use serde_json::{Value, json};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::prelude::*;

use crate::control::{OperationKind, OperationState};

/// Defensive upper bound on distinct `(method, route, status_class)` series stored in memory.
const MAX_HTTP_SERIES: usize = 2048;
/// Defensive upper bound on distinct `(method, route)` latency series stored in memory.
const MAX_HTTP_LATENCY_SERIES: usize = 512;

/// Output encoding for daemon `tracing` logs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl LogFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "text" | "compact" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => Err(format!(
                "invalid log format '{other}' (expected 'text' or 'json')"
            )),
        }
    }
}

/// Build the `EnvFilter` for daemon logging.
///
/// Precedence: explicit `--log-level` CLI flag -> `RUST_LOG` environment variable ->
/// default `"chaldea=info,warn"`.
pub fn build_env_filter(level_override: Option<&str>) -> Result<EnvFilter, String> {
    if let Some(raw) = level_override {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("log level cannot be empty".into());
        }
        // Allow bare levels like "debug" to target chaldea without flooding hyper/rustls.
        let directive = if trimmed.contains('=') || trimmed.contains(',') {
            trimmed.to_owned()
        } else {
            format!("chaldea={trimmed},warn")
        };
        return EnvFilter::try_new(&directive)
            .map_err(|err| format!("invalid --log-level '{trimmed}': {err}"));
    }
    if let Ok(env_val) = std::env::var("RUST_LOG")
        && !env_val.trim().is_empty()
    {
        return EnvFilter::try_new(&env_val)
            .map_err(|err| format!("invalid RUST_LOG '{env_val}': {err}"));
    }
    Ok(EnvFilter::new("chaldea=info,warn"))
}

/// Initialize the global `tracing` subscriber for the `chaldea uplink` daemon.
///
/// Writes to `stderr` so both foreground runs and `--detach` (`uplink.log`) capture structured
/// events. Uses `try_init()` so repeated calls in tests are harmless.
pub fn init_logging(format: LogFormat, level_override: Option<&str>) -> Result<(), String> {
    let filter = build_env_filter(level_override)?;
    match format {
        LogFormat::Text => {
            let ansi = std::io::stderr().is_terminal();
            let layer = tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_ansi(ansi)
                .with_target(true)
                .compact();
            let _ = tracing_subscriber::registry()
                .with(filter)
                .with(layer)
                .try_init();
        }
        LogFormat::Json => {
            let layer = tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_target(true)
                .json()
                .with_current_span(false)
                .with_span_list(false);
            let _ = tracing_subscriber::registry()
                .with(filter)
                .with(layer)
                .try_init();
        }
    }
    Ok(())
}

/// Normalize an HTTP method into a fixed closed set so arbitrary HTTP extension methods
/// cannot explode Prometheus label cardinality.
pub fn normalize_http_method(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        Method::PATCH => "PATCH",
        Method::HEAD => "HEAD",
        Method::OPTIONS => "OPTIONS",
        _ => "OTHER",
    }
}

/// Bucket an HTTP status code into a fixed status-class label.
pub fn status_class(code: u16) -> &'static str {
    match code {
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        500..=599 => "5xx",
        _ => "other",
    }
}

#[derive(Default)]
struct HttpCounters {
    /// `(method, route, status_class)` -> total count.
    requests: BTreeMap<(&'static str, String, &'static str), u64>,
    /// `(method, route)` -> `(count, total_duration_ms)`.
    latency: BTreeMap<(&'static str, String), (u64, u64)>,
}

/// In-process operational metrics collector shared across `App` and background supervisors.
pub struct SelfMetrics {
    started_at: Instant,
    http: Mutex<HttpCounters>,
    auth_unauthorized: AtomicU64,
    auth_forbidden: AtomicU64,
    operations: Mutex<BTreeMap<(OperationKind, OperationState), u64>>,
    supervised_restarts: Mutex<BTreeMap<&'static str, u64>>,
}

impl Default for SelfMetrics {
    fn default() -> Self {
        Self {
            started_at: Instant::now(),
            http: Mutex::new(HttpCounters::default()),
            auth_unauthorized: AtomicU64::new(0),
            auth_forbidden: AtomicU64::new(0),
            operations: Mutex::new(BTreeMap::new()),
            supervised_restarts: Mutex::new(BTreeMap::new()),
        }
    }
}

impl SelfMetrics {
    pub fn uptime_seconds(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn record_http_request(
        &self,
        method: &Method,
        matched_route: Option<&str>,
        status_code: u16,
        duration_ms: u64,
    ) {
        let method_label = normalize_http_method(method);
        let route_label = matched_route.unwrap_or("<unmatched>");
        let class = status_class(status_code);

        let mut http = self.http.lock().unwrap_or_else(|e| e.into_inner());

        let req_key = (method_label, route_label.to_owned(), class);
        if let Some(count) = http.requests.get_mut(&req_key) {
            *count = count.saturating_add(1);
        } else if http.requests.len() < MAX_HTTP_SERIES {
            http.requests.insert(req_key, 1);
        } else {
            let overflow = (method_label, "<overflow>".to_owned(), class);
            let entry = http.requests.entry(overflow).or_insert(0);
            *entry = entry.saturating_add(1);
        }

        let lat_key = (method_label, route_label.to_owned());
        if let Some((cnt, sum)) = http.latency.get_mut(&lat_key) {
            *cnt = cnt.saturating_add(1);
            *sum = sum.saturating_add(duration_ms);
        } else if http.latency.len() < MAX_HTTP_LATENCY_SERIES {
            http.latency.insert(lat_key, (1, duration_ms));
        } else {
            let overflow = (method_label, "<overflow>".to_owned());
            let (cnt, sum) = http.latency.entry(overflow).or_insert((0, 0));
            *cnt = cnt.saturating_add(1);
            *sum = sum.saturating_add(duration_ms);
        }
    }

    pub fn record_auth_unauthorized(&self) {
        self.auth_unauthorized.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_auth_forbidden(&self) {
        self.auth_forbidden.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_operation_outcome(&self, kind: OperationKind, state: OperationState) {
        let mut ops = self.operations.lock().unwrap_or_else(|e| e.into_inner());
        let entry = ops.entry((kind, state)).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    pub fn record_supervised_restart(&self, task: &'static str) {
        let mut map = self
            .supervised_restarts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(task).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    pub fn snapshot(&self, live: LiveSelfMetrics) -> SelfMetricsSnapshot {
        let (http_requests, http_latency) = {
            let http = self.http.lock().unwrap_or_else(|e| e.into_inner());
            (http.requests.clone(), http.latency.clone())
        };
        let operations = self
            .operations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let supervised_restarts = self
            .supervised_restarts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();

        SelfMetricsSnapshot {
            version: env!("CARGO_PKG_VERSION"),
            uptime_seconds: self.uptime_seconds(),
            http_requests,
            http_latency,
            auth_unauthorized: self.auth_unauthorized.load(Ordering::Relaxed),
            auth_forbidden: self.auth_forbidden.load(Ordering::Relaxed),
            operations,
            supervised_restarts,
            live,
        }
    }
}

/// Point-in-time live gauges/counters sampled from Uplink subsystems when rendering `/api/self-metrics`.
#[derive(Clone, Debug, Default)]
pub struct LiveSelfMetrics {
    pub metrics_stream_alive: bool,
    pub metrics_stream_samples: u64,
    pub metrics_stream_restarts: u64,
    pub operation_running: bool,
    pub sse_subscribers: BTreeMap<&'static str, usize>,
    pub gateway_hooks: Vec<(String, u64, u64)>,
    pub openai_active_streams: u64,
    pub openai_requests_total: u64,
    pub openai_errors_total: u64,
    pub api_keys_configured: usize,
    pub api_keys_active: usize,
}

/// Complete snapshot of Uplink's own operational metrics, renderable as Prometheus text or JSON.
#[derive(Clone, Debug)]
pub struct SelfMetricsSnapshot {
    pub version: &'static str,
    pub uptime_seconds: u64,
    pub http_requests: BTreeMap<(&'static str, String, &'static str), u64>,
    pub http_latency: BTreeMap<(&'static str, String), (u64, u64)>,
    pub auth_unauthorized: u64,
    pub auth_forbidden: u64,
    pub operations: BTreeMap<(OperationKind, OperationState), u64>,
    pub supervised_restarts: BTreeMap<&'static str, u64>,
    pub live: LiveSelfMetrics,
}

/// Escape a Prometheus label value per the 0.0.4 text exposition format (`\`, `"`, `\n`).
/// Strips other Unicode/ASCII control characters (including NUL, TAB, CR, ESC) so config-provided
/// label values cannot inject raw control bytes into Prometheus text responses.
pub fn escape_prom_label(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c if c.is_control() => {}
            _ => out.push(ch),
        }
    }
    out
}

impl SelfMetricsSnapshot {
    /// Render in Prometheus 0.0.4 text exposition format.
    pub fn to_prometheus(&self) -> String {
        use std::fmt::Write;
        let mut out = String::with_capacity(4096);

        let _ = writeln!(
            out,
            "# HELP chaldea_uplink_info Build and version metadata for Chaldea Uplink."
        );
        let _ = writeln!(out, "# TYPE chaldea_uplink_info gauge");
        let _ = writeln!(
            out,
            "chaldea_uplink_info{{version=\"{}\"}} 1",
            escape_prom_label(self.version)
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_uplink_uptime_seconds Seconds since Uplink started."
        );
        let _ = writeln!(out, "# TYPE chaldea_uplink_uptime_seconds gauge");
        let _ = writeln!(out, "chaldea_uplink_uptime_seconds {}", self.uptime_seconds);

        let _ = writeln!(
            out,
            "# HELP chaldea_http_requests_total Total HTTP API requests served by method, matched route, and status class."
        );
        let _ = writeln!(out, "# TYPE chaldea_http_requests_total counter");
        for ((method, route, class), count) in &self.http_requests {
            let _ = writeln!(
                out,
                "chaldea_http_requests_total{{method=\"{}\",route=\"{}\",status_class=\"{}\"}} {}",
                escape_prom_label(method),
                escape_prom_label(route),
                escape_prom_label(class),
                count
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_http_request_duration_ms HTTP API request duration in milliseconds by method and matched route."
        );
        let _ = writeln!(out, "# TYPE chaldea_http_request_duration_ms summary");
        for ((method, route), (count, sum)) in &self.http_latency {
            let m = escape_prom_label(method);
            let r = escape_prom_label(route);
            let _ = writeln!(
                out,
                "chaldea_http_request_duration_ms_sum{{method=\"{m}\",route=\"{r}\"}} {sum}"
            );
            let _ = writeln!(
                out,
                "chaldea_http_request_duration_ms_count{{method=\"{m}\",route=\"{r}\"}} {count}"
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_http_auth_failures_total Total rejected HTTP authentication/authorization attempts."
        );
        let _ = writeln!(out, "# TYPE chaldea_http_auth_failures_total counter");
        let _ = writeln!(
            out,
            "chaldea_http_auth_failures_total{{reason=\"unauthorized\"}} {}",
            self.auth_unauthorized
        );
        let _ = writeln!(
            out,
            "chaldea_http_auth_failures_total{{reason=\"forbidden\"}} {}",
            self.auth_forbidden
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_metrics_stream_alive Whether the Flare metrics stream is currently healthy (1 or 0)."
        );
        let _ = writeln!(out, "# TYPE chaldea_metrics_stream_alive gauge");
        let _ = writeln!(
            out,
            "chaldea_metrics_stream_alive {}",
            u8::from(self.live.metrics_stream_alive)
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_metrics_stream_samples_total Total samples ingested from the Flare metrics stream."
        );
        let _ = writeln!(out, "# TYPE chaldea_metrics_stream_samples_total counter");
        let _ = writeln!(
            out,
            "chaldea_metrics_stream_samples_total {}",
            self.live.metrics_stream_samples
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_metrics_stream_restarts_total Total restarts of the Flare metrics stream watcher."
        );
        let _ = writeln!(out, "# TYPE chaldea_metrics_stream_restarts_total counter");
        let _ = writeln!(
            out,
            "chaldea_metrics_stream_restarts_total {}",
            self.live.metrics_stream_restarts
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_supervised_task_restarts_total Total unexpected exits or panics recovered by the task supervisor."
        );
        let _ = writeln!(out, "# TYPE chaldea_supervised_task_restarts_total counter");
        for (task, count) in &self.supervised_restarts {
            let _ = writeln!(
                out,
                "chaldea_supervised_task_restarts_total{{task=\"{}\"}} {}",
                escape_prom_label(task),
                count
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_operation_running Whether a cluster control operation is currently running (1 or 0)."
        );
        let _ = writeln!(out, "# TYPE chaldea_operation_running gauge");
        let _ = writeln!(
            out,
            "chaldea_operation_running {}",
            u8::from(self.live.operation_running)
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_operations_total Completed control operations by kind and terminal state."
        );
        let _ = writeln!(out, "# TYPE chaldea_operations_total counter");
        for ((kind, state), count) in &self.operations {
            let _ = writeln!(
                out,
                "chaldea_operations_total{{kind=\"{}\",state=\"{}\"}} {}",
                kind.as_str(),
                state.as_str(),
                count
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_sse_subscribers Active Server-Sent Events subscribers by stream."
        );
        let _ = writeln!(out, "# TYPE chaldea_sse_subscribers gauge");
        for (stream, count) in &self.live.sse_subscribers {
            let _ = writeln!(
                out,
                "chaldea_sse_subscribers{{stream=\"{}\"}} {}",
                escape_prom_label(stream),
                count
            );
        }

        // Disambiguate escaped hook labels so distinct raw hook names that normalize identically
        // after control-char stripping (e.g. `"a\0b"` and `"ab"`) never emit duplicate series.
        let mut used_hook_labels = std::collections::BTreeSet::new();
        let hook_series: Vec<(String, u64, u64)> = self
            .live
            .gateway_hooks
            .iter()
            .map(|(hook, deliveries, failures)| {
                let base = escape_prom_label(hook);
                let mut candidate = base.clone();
                let mut suffix = 1usize;
                while !used_hook_labels.insert(candidate.clone()) {
                    suffix += 1;
                    candidate = format!("{base}#{suffix}");
                }
                (candidate, *deliveries, *failures)
            })
            .collect();

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_hook_deliveries_total Total outbound gateway sync hook deliveries."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_hook_deliveries_total counter");
        for (hook, deliveries, _) in &hook_series {
            let _ = writeln!(
                out,
                "chaldea_gateway_hook_deliveries_total{{hook=\"{hook}\"}} {deliveries}"
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_hook_failures_total Total failed outbound gateway sync hook deliveries."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_hook_failures_total counter");
        for (hook, _, failures) in &hook_series {
            let _ = writeln!(
                out,
                "chaldea_gateway_hook_failures_total{{hook=\"{hook}\"}} {failures}"
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_openai_active_streams Active in-flight OpenAI router streaming responses."
        );
        let _ = writeln!(out, "# TYPE chaldea_openai_active_streams gauge");
        let _ = writeln!(
            out,
            "chaldea_openai_active_streams {}",
            self.live.openai_active_streams
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_openai_requests_total Total requests handled by the built-in OpenAI router."
        );
        let _ = writeln!(out, "# TYPE chaldea_openai_requests_total counter");
        let _ = writeln!(
            out,
            "chaldea_openai_requests_total {}",
            self.live.openai_requests_total
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_openai_errors_total Total failed requests in the built-in OpenAI router."
        );
        let _ = writeln!(out, "# TYPE chaldea_openai_errors_total counter");
        let _ = writeln!(
            out,
            "chaldea_openai_errors_total {}",
            self.live.openai_errors_total
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_api_keys_configured Total API keys configured in keys.toml."
        );
        let _ = writeln!(out, "# TYPE chaldea_api_keys_configured gauge");
        let _ = writeln!(
            out,
            "chaldea_api_keys_configured {}",
            self.live.api_keys_configured
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_api_keys_active Non-expired API keys currently eligible for authentication."
        );
        let _ = writeln!(out, "# TYPE chaldea_api_keys_active gauge");
        let _ = writeln!(out, "chaldea_api_keys_active {}", self.live.api_keys_active);

        out
    }

    /// Render as a structured JSON object for operator tools and dashboards.
    pub fn to_json(&self) -> Value {
        let http_requests: Vec<Value> = self
            .http_requests
            .iter()
            .map(|((method, route, class), count)| {
                json!({
                    "method": method,
                    "route": route,
                    "status_class": class,
                    "count": count,
                })
            })
            .collect();
        let http_latency: Vec<Value> = self
            .http_latency
            .iter()
            .map(|((method, route), (count, sum_ms))| {
                json!({
                    "method": method,
                    "route": route,
                    "count": count,
                    "duration_ms_sum": sum_ms,
                })
            })
            .collect();
        let operations: Vec<Value> = self
            .operations
            .iter()
            .map(|((kind, state), count)| {
                json!({
                    "kind": kind,
                    "state": state,
                    "count": count,
                })
            })
            .collect();
        let gateway_hooks: Vec<Value> = self
            .live
            .gateway_hooks
            .iter()
            .map(|(hook, deliveries, failures)| {
                json!({
                    "hook": hook,
                    "deliveries": deliveries,
                    "failures": failures,
                })
            })
            .collect();

        json!({
            "version": self.version,
            "uptime_seconds": self.uptime_seconds,
            "http": {
                "requests": http_requests,
                "latency": http_latency,
                "auth_failures": {
                    "unauthorized": self.auth_unauthorized,
                    "forbidden": self.auth_forbidden,
                },
            },
            "metrics_stream": {
                "alive": self.live.metrics_stream_alive,
                "samples_total": self.live.metrics_stream_samples,
                "restarts_total": self.live.metrics_stream_restarts,
            },
            "supervised_task_restarts": self.supervised_restarts,
            "operations": {
                "running": self.live.operation_running,
                "outcomes": operations,
            },
            "sse_subscribers": self.live.sse_subscribers,
            "gateway_hooks": gateway_hooks,
            "openai": {
                "active_streams": self.live.openai_active_streams,
                "requests_total": self.live.openai_requests_total,
                "errors_total": self.live.openai_errors_total,
            },
            "api_keys": {
                "configured": self.live.api_keys_configured,
                "active": self.live.api_keys_active,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_methods_escapes_prom_labels_and_bounds_cardinality() {
        assert_eq!(normalize_http_method(&Method::GET), "GET");
        assert_eq!(normalize_http_method(&Method::POST), "POST");
        assert_eq!(
            normalize_http_method(&Method::from_bytes(b"PROPFIND").unwrap()),
            "OTHER"
        );
        assert_eq!(
            escape_prom_label("hook\"a\\b\nc\rd\0e\tf\x1bg"),
            "hook\\\"a\\\\b\\ncdefg"
        );
        assert_eq!(LogFormat::parse("text").unwrap(), LogFormat::Text);
        assert_eq!(LogFormat::parse("JSON").unwrap(), LogFormat::Json);
        assert!(LogFormat::parse("xml").is_err());

        let metrics = SelfMetrics::default();
        let custom = Method::from_bytes(b"ARBITRARY_VERB").unwrap();
        metrics.record_http_request(&custom, None, 404, 7);
        metrics.record_http_request(&Method::GET, Some("/api/health"), 200, 3);
        metrics.record_auth_unauthorized();
        metrics.record_auth_forbidden();
        metrics.record_operation_outcome(OperationKind::Start, OperationState::Succeeded);
        metrics.record_supervised_restart("metrics");

        let mut sse = BTreeMap::new();
        sse.insert("metrics", 2);
        let snap = metrics.snapshot(LiveSelfMetrics {
            metrics_stream_alive: true,
            metrics_stream_samples: 100,
            metrics_stream_restarts: 1,
            operation_running: false,
            sse_subscribers: sse,
            gateway_hooks: vec![("hook \"1\"".to_owned(), 5, 1)],
            openai_active_streams: 2,
            openai_requests_total: 42,
            openai_errors_total: 3,
            api_keys_configured: 4,
            api_keys_active: 3,
        });

        let prom = snap.to_prometheus();
        assert!(prom.contains(
            "chaldea_http_requests_total{method=\"OTHER\",route=\"<unmatched>\",status_class=\"4xx\"} 1"
        ));
        assert!(prom.contains(
            "chaldea_http_requests_total{method=\"GET\",route=\"/api/health\",status_class=\"2xx\"} 1"
        ));
        assert!(prom.contains("# TYPE chaldea_http_request_duration_ms summary"));
        assert!(prom.contains(
            "chaldea_http_request_duration_ms_sum{method=\"GET\",route=\"/api/health\"} 3"
        ));
        assert!(prom.contains(
            "chaldea_http_request_duration_ms_count{method=\"GET\",route=\"/api/health\"} 1"
        ));
        assert!(prom.contains("chaldea_http_auth_failures_total{reason=\"unauthorized\"} 1"));
        assert!(prom.contains("chaldea_http_auth_failures_total{reason=\"forbidden\"} 1"));
        assert!(prom.contains("chaldea_operations_total{kind=\"start\",state=\"succeeded\"} 1"));
        assert!(prom.contains("chaldea_supervised_task_restarts_total{task=\"metrics\"} 1"));
        assert!(prom.contains("chaldea_gateway_hook_deliveries_total{hook=\"hook \\\"1\\\"\"} 5"));
        assert!(prom.contains("chaldea_api_keys_configured 4"));
        assert!(prom.contains("chaldea_api_keys_active 3"));

        let js = snap.to_json();
        assert_eq!(js["http"]["auth_failures"]["unauthorized"], 1);
        assert_eq!(js["http"]["auth_failures"]["forbidden"], 1);
        assert_eq!(js["openai"]["requests_total"], 42);
        assert_eq!(js["api_keys"]["active"], 3);
    }

    #[test]
    fn http_series_cap_routes_overflow_without_unbounded_growth() {
        let metrics = SelfMetrics::default();
        for i in 0..(MAX_HTTP_SERIES + 50) {
            metrics.record_http_request(&Method::GET, Some(&format!("/r/{i}")), 200, 1);
        }
        let snap = metrics.snapshot(LiveSelfMetrics::default());
        assert!(snap.http_requests.len() <= MAX_HTTP_SERIES + 1);
        assert!(snap.http_latency.len() <= MAX_HTTP_LATENCY_SERIES + 1);
        assert_eq!(
            snap.http_requests
                .get(&("GET", "<overflow>".to_owned(), "2xx"))
                .copied(),
            Some(50)
        );
    }

    #[test]
    fn colliding_sanitized_gateway_hook_labels_are_disambiguated() {
        let metrics = SelfMetrics::default();
        let snap = metrics.snapshot(LiveSelfMetrics {
            gateway_hooks: vec![
                ("a\0b".to_owned(), 1, 0),
                ("ab".to_owned(), 2, 1),
                ("ab#2".to_owned(), 3, 2),
                ("a\tb".to_owned(), 4, 3),
            ],
            ..LiveSelfMetrics::default()
        });
        let prom = snap.to_prometheus();
        assert!(!prom.bytes().any(|b| b < 0x20 && b != b'\n'));

        let delivery_lines: Vec<&str> = prom
            .lines()
            .filter(|l| l.starts_with("chaldea_gateway_hook_deliveries_total{"))
            .collect();
        assert_eq!(delivery_lines.len(), 4);
        assert!(delivery_lines.contains(&"chaldea_gateway_hook_deliveries_total{hook=\"ab\"} 1"));
        assert!(delivery_lines.contains(&"chaldea_gateway_hook_deliveries_total{hook=\"ab#2\"} 2"));
        assert!(
            delivery_lines.contains(&"chaldea_gateway_hook_deliveries_total{hook=\"ab#2#2\"} 3")
        );
        assert!(delivery_lines.contains(&"chaldea_gateway_hook_deliveries_total{hook=\"ab#3\"} 4"));

        let unique_labels: std::collections::BTreeSet<&str> = delivery_lines
            .iter()
            .map(|l| l.split_once(' ').unwrap().0)
            .collect();
        assert_eq!(unique_labels.len(), 4);
    }
}
