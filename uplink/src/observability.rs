//! Structured logging (`tracing`) and bounded-cardinality self-metrics for Uplink.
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
use std::fmt::Write;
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
    pub openai_hotswaps: crate::openai::HotswapCounters,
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
///
/// Other ASCII/Unicode control characters are deliberately stripped so malformed inputs cannot
/// inject raw control bytes into Prometheus text responses; callers with untrusted label domains
/// (such as gateway hooks) disambiguate collisions explicitly.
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

        let hc = self.live.openai_hotswaps;
        let _ = writeln!(
            out,
            "# HELP chaldea_openai_hotswaps_total Total on-demand model hotswap events by outcome."
        );
        let _ = writeln!(out, "# TYPE chaldea_openai_hotswaps_total counter");
        for (outcome, val) in [
            ("succeeded", hc.succeeded),
            ("failed", hc.failed),
            ("rejected", hc.rejected),
            ("coalesced", hc.coalesced),
            ("timed_out", hc.timed_out),
            ("late_succeeded", hc.late_succeeded),
            ("idle_return", hc.idle_returns),
            ("idle_unload", hc.idle_unloads),
            ("lru_evict", hc.lru_evictions),
            ("wake_succeeded", hc.wakes_succeeded),
            ("wake_failed", hc.wakes_failed),
            ("wake_coalesced", hc.wakes_coalesced),
        ] {
            let _ = writeln!(
                out,
                "chaldea_openai_hotswaps_total{{outcome=\"{outcome}\"}} {val}"
            );
        }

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
                "hotswaps": {
                    "succeeded": self.live.openai_hotswaps.succeeded,
                    "failed": self.live.openai_hotswaps.failed,
                    "rejected": self.live.openai_hotswaps.rejected,
                    "coalesced": self.live.openai_hotswaps.coalesced,
                    "timed_out": self.live.openai_hotswaps.timed_out,
                    "late_succeeded": self.live.openai_hotswaps.late_succeeded,
                    "idle_returns": self.live.openai_hotswaps.idle_returns,
                    "idle_unloads": self.live.openai_hotswaps.idle_unloads,
                    "lru_evictions": self.live.openai_hotswaps.lru_evictions,
                    "wakes_succeeded": self.live.openai_hotswaps.wakes_succeeded,
                    "wakes_failed": self.live.openai_hotswaps.wakes_failed,
                    "wakes_coalesced": self.live.openai_hotswaps.wakes_coalesced,
                },
            },
            "api_keys": {
                "configured": self.live.api_keys_configured,
                "active": self.live.api_keys_active,
            },
        })
    }
}

struct PromFamily {
    help: &'static str,
    kind: &'static str,
    /// Map from full sample key (`metric_name` or `metric_name{labels}`) to formatted value.
    /// Guarantees contiguous grouping, strict deterministic ordering, and zero duplicate series.
    samples: BTreeMap<String, String>,
}

#[derive(Default)]
struct PromBuilder {
    families: BTreeMap<&'static str, PromFamily>,
}

impl PromBuilder {
    fn push(
        &mut self,
        name: &'static str,
        help: &'static str,
        kind: &'static str,
        labels: &[(&str, &str)],
        value: f64,
    ) {
        if !value.is_finite() {
            return;
        }
        let fam = self.families.entry(name).or_insert_with(|| PromFamily {
            help,
            kind,
            samples: BTreeMap::new(),
        });
        let mut key = String::from(name);
        if !labels.is_empty() {
            key.push('{');
            for (idx, (k, v)) in labels.iter().enumerate() {
                if idx > 0 {
                    key.push(',');
                }
                key.push_str(k);
                key.push_str("=\"");
                key.push_str(&escape_prom_label(v));
                key.push('"');
            }
            key.push('}');
        }
        let formatted = if value == 0.0 {
            "0".to_owned()
        } else if value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
            format!("{}", value as i64)
        } else {
            format!("{value}")
        };
        fam.samples.insert(key, formatted);
    }

    fn gauge(&mut self, name: &'static str, help: &'static str, labels: &[(&str, &str)], val: f64) {
        self.push(name, help, "gauge", labels, val);
    }

    fn counter(
        &mut self,
        name: &'static str,
        help: &'static str,
        labels: &[(&str, &str)],
        val: f64,
    ) {
        if val < 0.0 {
            return;
        }
        self.push(name, help, "counter", labels, val);
    }

    fn finish(self) -> String {
        let mut out = String::with_capacity(8192);
        for (name, fam) in self.families {
            if fam.samples.is_empty() {
                continue;
            }
            // Escape `\` and `\n` per Prometheus 0.0.4 `# HELP` rules so future HELP strings can
            // never break line-protocol framing.
            let help = fam.help.replace('\\', "\\\\").replace('\n', "\\n");
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} {}", fam.kind);
            for (series, val) in fam.samples {
                let _ = writeln!(out, "{series} {val}");
            }
        }
        out
    }
}

fn json_f64(v: &Value) -> Option<f64> {
    v.as_f64().filter(|n| n.is_finite())
}

struct RequestHistogramPromSpec {
    field: &'static str,
    count_name: &'static str,
    sum_name: &'static str,
    p50_name: &'static str,
    p95_name: &'static str,
    p99_name: &'static str,
    count_help: &'static str,
    sum_help: &'static str,
    p50_help: &'static str,
    p95_help: &'static str,
    p99_help: &'static str,
}

macro_rules! request_hist_spec {
    ($field:literal, $desc:literal) => {
        RequestHistogramPromSpec {
            field: $field,
            count_name: concat!("chaldea_flare_request_", $field, "_count"),
            sum_name: concat!("chaldea_flare_request_", $field, "_sum"),
            p50_name: concat!("chaldea_flare_request_", $field, "_p50"),
            p95_name: concat!("chaldea_flare_request_", $field, "_p95"),
            p99_name: concat!("chaldea_flare_request_", $field, "_p99"),
            count_help: concat!("Total observations for Flare request ", $desc, "."),
            sum_help: concat!("Cumulative sum for Flare request ", $desc, "."),
            p50_help: concat!("Estimated p50 quantile for Flare request ", $desc, "."),
            p95_help: concat!("Estimated p95 quantile for Flare request ", $desc, "."),
            p99_help: concat!("Estimated p99 quantile for Flare request ", $desc, "."),
        }
    };
}

const REQUEST_HISTOGRAM_SPECS: &[RequestHistogramPromSpec] = &[
    request_hist_spec!("queue_seconds", "queue duration in seconds"),
    request_hist_spec!("prefill_seconds", "prefill duration in seconds"),
    request_hist_spec!("decode_seconds", "decode duration in seconds"),
    request_hist_spec!("inference_seconds", "inference duration in seconds"),
    request_hist_spec!("e2e_seconds", "end-to-end duration in seconds"),
    request_hist_spec!("ttft_seconds", "time to first token in seconds"),
    request_hist_spec!("tpot_seconds", "time per output token in seconds"),
    request_hist_spec!("itl_seconds", "inter-token latency in seconds"),
    request_hist_spec!("prompt_tokens", "prompt token count"),
    request_hist_spec!("prefill_computed_tokens", "computed prefill token count"),
    request_hist_spec!("generated_tokens", "generated token count"),
    request_hist_spec!("max_tokens", "requested max_tokens limit"),
    request_hist_spec!("preemptions", "KV preemption count"),
    request_hist_spec!("choices", "requested choice count"),
    request_hist_spec!(
        "max_choice_generated_tokens",
        "max generated tokens across choices"
    ),
];

/// Render live cluster GPU, memory, host, RDMA (including hardware error counters), inference,
/// KV cache, MTP, Engram, and UPS telemetry in Prometheus 0.0.4 text exposition format.
///
/// Uses the `chaldea_cluster_*` namespace (distinct from `/api/self-metrics`'s `chaldea_*`
/// daemon self-metrics) so both endpoints can be scraped by the same Prometheus instance without
/// metric-name collisions.
pub fn render_cluster_prometheus(live: &Value, ups: Option<&Value>, stream_alive: bool) -> String {
    let mut b = PromBuilder::default();

    b.gauge(
        "chaldea_cluster_metrics_stream_up",
        "Whether Uplink's cluster metrics stream is currently receiving fresh samples (1=up, 0=down).",
        &[],
        if stream_alive { 1.0 } else { 0.0 },
    );
    if let Some(at_ms) = live.get("at").and_then(json_f64)
        && at_ms > 0.0
    {
        b.gauge(
            "chaldea_cluster_last_sample_timestamp_seconds",
            "Unix timestamp in seconds of the most recent cluster telemetry sample ingested by Uplink.",
            &[],
            at_ms / 1000.0,
        );
    }

    if let Some(nodes_obj) = live.get("nodes").and_then(Value::as_object) {
        let mut node_names: Vec<&str> = nodes_obj.keys().map(String::as_str).collect();
        node_names.sort_unstable();
        let mut reachable_count = 0u64;

        for node_name in &node_names {
            let Some(node) = nodes_obj.get(*node_name) else {
                continue;
            };
            let reachable = node
                .get("reachable")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if reachable {
                reachable_count += 1;
            }
            let nlbl = [("node", *node_name)];
            b.gauge(
                "chaldea_cluster_node_reachable",
                "Whether the cluster node is currently reachable (1=reachable, 0=unreachable).",
                &nlbl,
                if reachable { 1.0 } else { 0.0 },
            );
            // Skip per-node hardware gauges when unreachable so Prometheus observes a clean
            // staleness gap instead of frozen pre-outage temperatures/utilization.
            if !reachable {
                continue;
            }

            if let Some(v) = node.get("memory_total").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_node_memory_total_bytes",
                    "Total memory reported for the cluster node in bytes.",
                    &nlbl,
                    v,
                );
            }
            if let Some(v) = node.get("memory_free").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_node_memory_free_bytes",
                    "Free memory reported for the cluster node in bytes.",
                    &nlbl,
                    v,
                );
            }

            if let Some(host) = node.get("host").and_then(Value::as_object) {
                if let Some(cpu_pct) = host.get("cpu_pct").and_then(json_f64) {
                    b.gauge(
                        "chaldea_cluster_node_cpu_utilization_ratio",
                        "Host CPU utilization ratio (0..1).",
                        &nlbl,
                        (cpu_pct / 100.0).clamp(0.0, 1.0),
                    );
                }
                if let Some(v) = host.get("cpu_temp_c").and_then(json_f64) {
                    b.gauge(
                        "chaldea_cluster_node_cpu_temperature_celsius",
                        "Host CPU/SoC temperature in Celsius.",
                        &nlbl,
                        v,
                    );
                }
                if let Some(v) = host.get("host_power_w").and_then(json_f64) {
                    b.gauge(
                        "chaldea_cluster_node_host_power_watts",
                        "Host socket/board power draw in watts.",
                        &nlbl,
                        v,
                    );
                }
                for (field, metric, help) in [
                    (
                        "net_rx_bps",
                        "chaldea_cluster_node_net_rx_bytes_per_second",
                        "Physical NIC receive throughput in bytes per second.",
                    ),
                    (
                        "net_tx_bps",
                        "chaldea_cluster_node_net_tx_bytes_per_second",
                        "Physical NIC transmit throughput in bytes per second.",
                    ),
                    (
                        "rdma_rx_bps",
                        "chaldea_cluster_node_rdma_rx_bytes_per_second",
                        "ConnectX-7 RDMA/RoCE receive throughput in bytes per second.",
                    ),
                    (
                        "rdma_tx_bps",
                        "chaldea_cluster_node_rdma_tx_bytes_per_second",
                        "ConnectX-7 RDMA/RoCE transmit throughput in bytes per second.",
                    ),
                    (
                        "disk_read_bps",
                        "chaldea_cluster_node_disk_read_bytes_per_second",
                        "Physical block device read throughput in bytes per second.",
                    ),
                    (
                        "disk_write_bps",
                        "chaldea_cluster_node_disk_write_bytes_per_second",
                        "Physical block device write throughput in bytes per second.",
                    ),
                ] {
                    if let Some(v) = host.get(field).and_then(json_f64) {
                        b.gauge(metric, help, &nlbl, v);
                    }
                }

                if let Some(links) = host.get("rdma_links").and_then(Value::as_array) {
                    for link in links {
                        let Some(port) = link.get("port").and_then(Value::as_str) else {
                            continue;
                        };
                        let state = link.get("state").and_then(Value::as_str).unwrap_or("");
                        let active = crate::sys::is_rdma_link_active(
                            link.get("active").and_then(Value::as_bool),
                            state,
                        );
                        let plbl = [("node", *node_name), ("port", port)];
                        b.gauge(
                            "chaldea_cluster_rdma_link_up",
                            "Whether the ConnectX-7 RDMA port link state is ACTIVE (1=active, 0=down/other).",
                            &plbl,
                            if active { 1.0 } else { 0.0 },
                        );
                        if let Some(rate) = link.get("rate_gbps").and_then(json_f64) {
                            b.gauge(
                                "chaldea_cluster_rdma_link_rate_gbps",
                                "Negotiated ConnectX-7 RDMA link rate in Gb/s.",
                                &plbl,
                                rate,
                            );
                        }
                        if let Some(errs) = link.get("errors").and_then(Value::as_object) {
                            for counter_name in [
                                "port_rcv_errors",
                                "port_xmit_discards",
                                "link_downed",
                                "symbol_error",
                                "local_link_integrity_errors",
                                "out_of_sequence",
                                "packet_seq_err",
                                "roce_adp_retrans",
                            ] {
                                if let Some(val) = errs.get(counter_name).and_then(json_f64) {
                                    b.counter(
                                        "chaldea_cluster_rdma_errors_total",
                                        "Cumulative ConnectX-7 RDMA/RoCE hardware error and retransmission counters.",
                                        &[
                                            ("node", *node_name),
                                            ("port", port),
                                            ("counter", counter_name),
                                        ],
                                        val,
                                    );
                                }
                            }
                        }
                        if let Some(delta) = link.get("errors_delta").and_then(|v| {
                            serde_json::from_value::<crate::sys::RdmaErrorCounters>(v.clone()).ok()
                        }) {
                            b.gauge(
                                "chaldea_cluster_rdma_errors_delta_5m",
                                "Trailing 5-minute ConnectX-7 RDMA error delta grouped by category (physical vs congestion).",
                                &[
                                    ("node", *node_name),
                                    ("port", port),
                                    ("category", "physical"),
                                ],
                                delta.physical_errors() as f64,
                            );
                            b.gauge(
                                "chaldea_cluster_rdma_errors_delta_5m",
                                "Trailing 5-minute ConnectX-7 RDMA error delta grouped by category (physical vs congestion).",
                                &[
                                    ("node", *node_name),
                                    ("port", port),
                                    ("category", "congestion"),
                                ],
                                delta.congestion_errors() as f64,
                            );
                        }
                    }
                }
            }

            if let Some(gpus) = node.get("gpus").and_then(Value::as_array) {
                let mut seen_gpu_ids = std::collections::BTreeSet::new();
                for (pos, gpu) in gpus.iter().enumerate() {
                    let idx_num = gpu
                        .get("index")
                        .and_then(Value::as_u64)
                        .unwrap_or(pos as u64);
                    let mut idx_str = idx_num.to_string();
                    if !seen_gpu_ids.insert(idx_str.clone()) {
                        tracing::warn!(
                            node = %node_name,
                            gpu_index = idx_num,
                            position = pos,
                            "duplicate GPU index in cluster telemetry; disambiguating Prometheus label"
                        );
                        idx_str = format!("{idx_num}#{pos}");
                        seen_gpu_ids.insert(idx_str.clone());
                    }
                    let glbl = [("node", *node_name), ("gpu", idx_str.as_str())];

                    if let Some(util) = gpu.get("utilization").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_gpu_utilization_ratio",
                            "GPU compute utilization ratio (0..1).",
                            &glbl,
                            (util / 100.0).clamp(0.0, 1.0),
                        );
                    }
                    if let Some(v) = gpu.get("temperature").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_gpu_temperature_celsius",
                            "GPU temperature in Celsius.",
                            &glbl,
                            v,
                        );
                    }
                    if let Some(v) = gpu.get("power_w").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_gpu_power_watts",
                            "GPU power draw in watts.",
                            &glbl,
                            v,
                        );
                    }
                    if let Some(v) = gpu.get("power_limit_w").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_gpu_power_limit_watts",
                            "GPU configured power limit in watts.",
                            &glbl,
                            v,
                        );
                    }
                    if let Some(v) = gpu.get("clock_mhz").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_gpu_clock_sm_mhz",
                            "Current GPU SM clock frequency in MHz.",
                            &glbl,
                            v,
                        );
                    }
                    if let Some(v) = gpu.get("memory_total").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_gpu_memory_total_bytes",
                            "Total GPU memory in bytes.",
                            &glbl,
                            v,
                        );
                    }
                    if let Some(v) = gpu.get("memory_free").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_gpu_memory_free_bytes",
                            "Free GPU memory in bytes.",
                            &glbl,
                            v,
                        );
                    }
                    if let Some(throttle) = gpu.get("throttle").and_then(Value::as_array) {
                        let util = gpu.get("utilization").and_then(json_f64).unwrap_or(0.0);
                        let active_throttle = throttle
                            .iter()
                            .filter_map(Value::as_str)
                            .any(|t| !(util < 5.0 && t.to_ascii_lowercase().contains("idle")));
                        b.gauge(
                            "chaldea_cluster_gpu_throttled",
                            "Whether the GPU has an active non-idle throttle reason (1=throttled, 0=normal).",
                            &glbl,
                            if active_throttle { 1.0 } else { 0.0 },
                        );
                    }
                }
            }
        }

        b.gauge(
            "chaldea_cluster_nodes_total",
            "Total number of cluster nodes tracked by Uplink.",
            &[],
            node_names.len() as f64,
        );
        b.gauge(
            "chaldea_cluster_nodes_reachable",
            "Number of currently reachable cluster nodes.",
            &[],
            reachable_count as f64,
        );
    }

    if let Some(groups_obj) = live.get("groups").and_then(Value::as_object) {
        let mut group_names: Vec<&str> = groups_obj.keys().map(String::as_str).collect();
        group_names.sort_unstable();

        for gname in group_names {
            let Some(group) = groups_obj.get(gname) else {
                continue;
            };
            let running = group
                .get("running")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let serving = group
                .get("serving")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let model = group
                .get("detail")
                .and_then(|d| d.get("model"))
                .and_then(|m| m.get("id"))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    group
                        .get("model")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                })
                .unwrap_or("");
            // Label taxonomy for group telemetry:
            // - `lifecycle_lbl` (`{group}` only): lifecycle gauges (`chaldea_cluster_group_running`,
            //   `chaldea_cluster_group_serving`) and per-launch Flare request/cache histogram metrics
            //   (`chaldea_flare_*`) omit `model` so hot-swapping models on a group updates one stable
            //   series without leaving competing stale series across Prometheus's staleness window.
            // - `glbl` (`{group, model}`): model-attributed throughput, KV, MTP, Engram, and runtime
            //   gauges (`chaldea_cluster_group_*`) intentionally carry `model` so queries can compare
            //   throughput and speculative acceptance across models served by the same group;
            //   aggregations across model swaps should group by `{group, model}` or filter active series.
            let lifecycle_lbl = [("group", gname)];
            let glbl = [("group", gname), ("model", model)];

            b.gauge(
                "chaldea_cluster_group_running",
                "Whether the Flare serving group is running (1=running, 0=stopped).",
                &lifecycle_lbl,
                if running { 1.0 } else { 0.0 },
            );
            b.gauge(
                "chaldea_cluster_group_serving",
                "Whether the Flare serving group is ready and serving requests (1=serving, 0=not serving).",
                &lifecycle_lbl,
                if serving { 1.0 } else { 0.0 },
            );
            // Only emit runtime throughput, request, KV, and detail series while the group is
            // running so stopped groups do not export frozen gauges from their previous launch.
            if !running {
                continue;
            }
            if let Some(up) = group.get("uptime_seconds").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_group_uptime_seconds",
                    "Serving group uptime in seconds.",
                    &glbl,
                    up,
                );
            }

            if let Some(latest) = group.get("latest").and_then(Value::as_object) {
                for (field, metric, help) in [
                    (
                        "prefill_tps",
                        "chaldea_cluster_group_prefill_tokens_per_second",
                        "Prompt prefill throughput in tokens per second.",
                    ),
                    (
                        "generation_tps",
                        "chaldea_cluster_group_generation_tokens_per_second",
                        "Decode generation throughput in tokens per second.",
                    ),
                    (
                        "reused_tps",
                        "chaldea_cluster_group_reused_tokens_per_second",
                        "Prefix-cache reused tokens per second.",
                    ),
                    (
                        "active",
                        "chaldea_cluster_group_active_requests",
                        "In-flight active inference requests.",
                    ),
                    (
                        "pending",
                        "chaldea_cluster_group_pending_requests",
                        "Queued pending inference requests.",
                    ),
                    (
                        "first_response_median_seconds",
                        "chaldea_cluster_group_ttft_median_seconds",
                        "Median time to first token (TTFT) in seconds.",
                    ),
                    (
                        "kv_total_tokens",
                        "chaldea_cluster_group_kv_total_tokens",
                        "Total KV cache capacity in tokens.",
                    ),
                    (
                        "kv_free_tokens",
                        "chaldea_cluster_group_kv_free_tokens",
                        "Free KV cache capacity in tokens.",
                    ),
                    (
                        "kv_cached_tokens",
                        "chaldea_cluster_group_kv_cached_tokens",
                        "Prefix-cached KV tokens retained.",
                    ),
                ] {
                    if let Some(v) = latest.get(field).and_then(json_f64) {
                        b.gauge(metric, help, &glbl, v);
                    }
                }
                // Per-launch monotonic totals (reset to 0 when the group restarts; Prometheus
                // `rate()`/`increase()` handles counter resets within a launch).
                if let Some(v) = latest.get("completed").and_then(json_f64) {
                    b.counter(
                        "chaldea_cluster_group_completed_requests_total",
                        "Total completed inference requests for the current launch (resets on group restart).",
                        &glbl,
                        v,
                    );
                }
                if let Some(v) = latest.get("failed").and_then(json_f64) {
                    b.counter(
                        "chaldea_cluster_group_failed_requests_total",
                        "Total failed inference requests for the current launch (resets on group restart).",
                        &glbl,
                        v,
                    );
                }
            }

            if let Some(v) = group
                .get("detail")
                .and_then(|d| d.get("mtp_accept_rate"))
                .and_then(json_f64)
                .or_else(|| {
                    group
                        .get("latest")
                        .and_then(|l| l.get("accept_rate"))
                        .and_then(json_f64)
                })
            {
                b.gauge(
                    "chaldea_cluster_group_mtp_accept_ratio",
                    "Speculative decoding (MTP) draft token acceptance ratio (0..1).",
                    &glbl,
                    v,
                );
            }

            if let Some(v) = group
                .get("detail")
                .and_then(|d| d.get("mean_toks_per_step"))
                .and_then(json_f64)
                .or_else(|| {
                    group
                        .get("latest")
                        .and_then(|l| l.get("mean_toks_per_step"))
                        .and_then(json_f64)
                })
            {
                b.gauge(
                    "chaldea_cluster_group_mtp_tokens_per_step",
                    "Mean emitted tokens per speculative decode step.",
                    &glbl,
                    v,
                );
            }

            if let Some(detail) = group.get("detail").and_then(Value::as_object) {
                if let Some(step_ms) = detail.get("step_ms").and_then(json_f64) {
                    b.gauge(
                        "chaldea_cluster_group_step_latency_seconds",
                        "Current decode step latency in seconds.",
                        &glbl,
                        step_ms / 1000.0,
                    );
                }
                if let Some(v) = detail.get("cache_hit_rate").and_then(json_f64) {
                    b.gauge(
                        "chaldea_cluster_group_prefix_cache_hit_ratio",
                        "Prefix KV cache hit ratio (0..1).",
                        &glbl,
                        v,
                    );
                }
                if let Some(v) = detail.get("swapped_requests").and_then(json_f64) {
                    b.gauge(
                        "chaldea_cluster_group_swapped_requests",
                        "Requests waiting for readmission after KV page preemption.",
                        &glbl,
                        v,
                    );
                }
                if let Some(v) = detail.get("speculative_draft_tokens").and_then(json_f64) {
                    b.gauge(
                        "chaldea_cluster_group_speculative_draft_tokens",
                        "Maximum speculative draft tokens per request in selected CUDA graphs.",
                        &glbl,
                        v,
                    );
                }
                if let Some(reasons) = detail.get("finish_reasons").and_then(Value::as_object) {
                    for (reason, raw) in reasons {
                        if let Some(v) = json_f64(raw)
                            && v >= 0.0
                        {
                            let rlbl = [
                                ("group", gname),
                                ("model", model),
                                ("finish_reason", reason.as_str()),
                            ];
                            b.counter(
                                "chaldea_cluster_group_requests_finished_total",
                                "Terminal text generations by finish reason.",
                                &rlbl,
                                v,
                            );
                        }
                    }
                }
                if let Some(clamps) = detail.get("sampling_clamps").and_then(Value::as_object) {
                    for (param, raw) in clamps {
                        if let Some(v) = json_f64(raw)
                            && v >= 0.0
                        {
                            let clbl = [
                                ("group", gname),
                                ("model", model),
                                ("parameter", param.as_str()),
                            ];
                            b.counter(
                                "chaldea_cluster_group_sampling_parameter_clamped_total",
                                "Sampling parameter clamp occurrences by parameter.",
                                &clbl,
                                v,
                            );
                        }
                    }
                }
                if let Some(engram) = detail.get("engram").and_then(Value::as_object) {
                    if let Some(v) = engram.get("row_cache_hit_rate").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_group_engram_hit_ratio",
                            "Engram/PLE row-cache hit ratio (0..1).",
                            &glbl,
                            v,
                        );
                    }
                    if let Some(v) = engram.get("gathers_per_sec").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_group_engram_gathers_per_second",
                            "Engram/PLE table gathers per second.",
                            &glbl,
                            v,
                        );
                    }
                    if let Some(v) = engram.get("disk_read_bps").and_then(json_f64) {
                        b.gauge(
                            "chaldea_cluster_group_engram_disk_read_bytes_per_second",
                            "Engram/PLE NVMe direct-I/O read throughput in bytes per second.",
                            &glbl,
                            v,
                        );
                    }
                }
                if let Some(codec) = detail.get("kv_codec").and_then(Value::as_object)
                    && let Some(v) = codec.get("compression_ratio").and_then(json_f64)
                {
                    b.gauge(
                        "chaldea_cluster_group_kv_codec_compression_ratio",
                        "Lossless KV-cache checkpoint compression ratio (original/stored).",
                        &glbl,
                        v,
                    );
                }
                if let Some(rm) = detail.get("request_metrics").and_then(Value::as_object) {
                    for spec in REQUEST_HISTOGRAM_SPECS {
                        if let Some(hist) = rm.get(spec.field).and_then(Value::as_object)
                            && let Some(count) = hist.get("count").and_then(json_f64)
                            && count > 0.0
                        {
                            b.counter(spec.count_name, spec.count_help, &lifecycle_lbl, count);
                            if let Some(sum) = hist.get("sum").and_then(json_f64) {
                                b.counter(spec.sum_name, spec.sum_help, &lifecycle_lbl, sum);
                            }
                            if let Some(p50) = hist.get("p50").and_then(json_f64) {
                                b.gauge(spec.p50_name, spec.p50_help, &lifecycle_lbl, p50);
                            }
                            if let Some(p95) = hist.get("p95").and_then(json_f64) {
                                b.gauge(spec.p95_name, spec.p95_help, &lifecycle_lbl, p95);
                            }
                            if let Some(p99) = hist.get("p99").and_then(json_f64) {
                                b.gauge(spec.p99_name, spec.p99_help, &lifecycle_lbl, p99);
                            }
                        }
                    }
                    if let Some(v) = rm.get("output_limited_total").and_then(json_f64) {
                        b.counter(
                            "chaldea_flare_requests_output_limited_total",
                            "Total requests stopped due to hitting max_tokens output limit.",
                            &lifecycle_lbl,
                            v,
                        );
                    }
                    if let Some(v) = rm.get("cache_lookup_tokens_total").and_then(json_f64) {
                        b.counter(
                            "chaldea_flare_cache_lookup_tokens_total",
                            "Total prompt tokens checked against the prefix KV cache.",
                            &lifecycle_lbl,
                            v,
                        );
                    }
                    if let Some(v) = rm.get("cache_reused_tokens_total").and_then(json_f64) {
                        b.counter(
                            "chaldea_flare_cache_reused_tokens_total",
                            "Total prompt tokens reused from the prefix KV cache.",
                            &lifecycle_lbl,
                            v,
                        );
                    }
                    if let Some(v) = rm.get("prefix_cache_token_hit_rate").and_then(json_f64) {
                        b.gauge(
                            "chaldea_flare_prefix_cache_token_hit_rate",
                            "Cumulative prefix KV cache token hit ratio (reused / lookup, 0..1).",
                            &lifecycle_lbl,
                            v,
                        );
                    }
                    let host_lookup = rm
                        .get("host_cache_lookup_tokens_total")
                        .and_then(json_f64)
                        .filter(|v| *v >= 0.0);
                    let host_reused = rm
                        .get("host_cache_reused_tokens_total")
                        .and_then(json_f64)
                        .filter(|v| *v >= 0.0);
                    let host_hit_rate = rm.get("host_cache_token_hit_rate").and_then(json_f64);
                    let has_host_cache =
                        host_lookup.is_some_and(|v| v > 0.0) || host_hit_rate.is_some();
                    if has_host_cache {
                        if let Some(v) = host_lookup {
                            b.counter(
                                "chaldea_flare_host_cache_lookup_tokens_total",
                                "Total prompt tokens checked against the host-tier prefix KV cache.",
                                &lifecycle_lbl,
                                v,
                            );
                        }
                        b.counter(
                            "chaldea_flare_host_cache_reused_tokens_total",
                            "Total prompt tokens reused from the host-tier prefix KV cache.",
                            &lifecycle_lbl,
                            host_reused.unwrap_or(0.0),
                        );
                        if let Some(v) = host_hit_rate {
                            b.gauge(
                                "chaldea_flare_host_cache_token_hit_rate",
                                "Cumulative host-tier prefix KV cache token hit ratio (reused / lookup, 0..1).",
                                &lifecycle_lbl,
                                v,
                            );
                        }
                    }
                    if let Some(v) = rm.get("parked_requests").and_then(json_f64) {
                        b.gauge(
                            "chaldea_flare_parked_requests",
                            "Requests currently parked waiting for KV cache readmission.",
                            &lifecycle_lbl,
                            v,
                        );
                    }
                    if let Some(rejs) = rm.get("admission_rejections").and_then(Value::as_object) {
                        for (reason, raw) in rejs {
                            if let Some(v) = json_f64(raw)
                                && v >= 0.0
                            {
                                let rlbl = [("group", gname), ("reason", reason.as_str())];
                                b.counter(
                                    "chaldea_flare_admission_rejections_total",
                                    "Total request admission rejections by reason.",
                                    &rlbl,
                                    v,
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    if let Some(ups) = ups.and_then(Value::as_object)
        && ups.get("enabled").and_then(Value::as_bool) == Some(true)
    {
        let ups_name = ups.get("ups_name").and_then(Value::as_str).unwrap_or("ups");
        let conn = ups
            .get("connection_state")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let ulbl = [("ups", ups_name)];

        b.gauge(
            "chaldea_cluster_ups_reachable",
            "Whether NUT upsd returned a fresh reading (1=ok, 0=stale/unreachable/starting).",
            &ulbl,
            if conn == "ok" { 1.0 } else { 0.0 },
        );
        b.gauge(
            "chaldea_cluster_ups_data_stale",
            "Whether NUT upsd reported ERR DATA-STALE (1=stale, 0=not stale).",
            &ulbl,
            if conn == "stale" { 1.0 } else { 0.0 },
        );
        // Only emit reading-derived UPS gauges when NUT returned a fresh `ok` reading; during
        // `stale`/`unreachable`/`starting`, `ups.snapshot()` retains `last_reading` for UI
        // context, which must not be re-exported as live online/charge gauges to Prometheus.
        if conn == "ok" {
            if let Some(v) = ups.get("on_line").and_then(Value::as_bool) {
                b.gauge(
                    "chaldea_cluster_ups_online",
                    "Whether the UPS is on utility mains power (1=OL, 0=not OL).",
                    &ulbl,
                    if v { 1.0 } else { 0.0 },
                );
            }
            if let Some(v) = ups.get("on_battery").and_then(Value::as_bool) {
                b.gauge(
                    "chaldea_cluster_ups_on_battery",
                    "Whether the UPS is running on battery (1=OB, 0=not OB).",
                    &ulbl,
                    if v { 1.0 } else { 0.0 },
                );
            }
            if let Some(v) = ups.get("low_battery").and_then(Value::as_bool) {
                b.gauge(
                    "chaldea_cluster_ups_low_battery",
                    "Whether the UPS reports a low battery state (1=LB, 0=normal).",
                    &ulbl,
                    if v { 1.0 } else { 0.0 },
                );
            }
            if let Some(v) = ups.get("battery_charge").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_ups_battery_charge_ratio",
                    "UPS battery charge level ratio (0..1).",
                    &ulbl,
                    (v / 100.0).clamp(0.0, 1.0),
                );
            }
            if let Some(v) = ups.get("battery_runtime_secs").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_ups_battery_runtime_seconds",
                    "Estimated remaining UPS battery runtime in seconds.",
                    &ulbl,
                    v,
                );
            }
            if let Some(v) = ups.get("load_pct").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_ups_load_ratio",
                    "UPS output load ratio (0..1).",
                    &ulbl,
                    (v / 100.0).clamp(0.0, 1.0),
                );
            }
            if let Some(v) = ups.get("estimated_load_w").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_ups_estimated_load_watts",
                    "Estimated UPS active output load in watts.",
                    &ulbl,
                    v,
                );
            }
            if let Some(v) = ups.get("input_voltage").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_ups_input_voltage_volts",
                    "UPS input line voltage in volts.",
                    &ulbl,
                    v,
                );
            }
            if let Some(v) = ups.get("output_voltage").and_then(json_f64) {
                b.gauge(
                    "chaldea_cluster_ups_output_voltage_volts",
                    "UPS output voltage in volts.",
                    &ulbl,
                    v,
                );
            }
        }
    }

    b.finish()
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
            openai_hotswaps: crate::openai::HotswapCounters {
                succeeded: 4,
                failed: 1,
                rejected: 2,
                coalesced: 3,
                timed_out: 1,
                late_succeeded: 1,
                idle_returns: 1,
                idle_unloads: 2,
                lru_evictions: 1,
                wakes_succeeded: 2,
                wakes_failed: 1,
                wakes_coalesced: 4,
            },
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
        assert!(prom.contains("chaldea_openai_hotswaps_total{outcome=\"succeeded\"} 4"));
        assert!(prom.contains("chaldea_openai_hotswaps_total{outcome=\"coalesced\"} 3"));
        assert!(prom.contains("chaldea_openai_hotswaps_total{outcome=\"idle_return\"} 1"));
        assert!(prom.contains("chaldea_openai_hotswaps_total{outcome=\"wake_succeeded\"} 2"));
        assert!(prom.contains("chaldea_openai_hotswaps_total{outcome=\"wake_failed\"} 1"));
        assert!(prom.contains("chaldea_openai_hotswaps_total{outcome=\"wake_coalesced\"} 4"));

        let js = snap.to_json();
        assert_eq!(js["http"]["auth_failures"]["unauthorized"], 1);
        assert_eq!(js["http"]["auth_failures"]["forbidden"], 1);
        assert_eq!(js["openai"]["requests_total"], 42);
        assert_eq!(js["openai"]["hotswaps"]["succeeded"], 4);
        assert_eq!(js["openai"]["hotswaps"]["wakes_succeeded"], 2);
        assert_eq!(js["openai"]["hotswaps"]["wakes_failed"], 1);
        assert_eq!(js["openai"]["hotswaps"]["wakes_coalesced"], 4);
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

    #[test]
    fn renders_cluster_prometheus_with_contiguous_families_rdma_inference_and_ups() {
        let live = json!({
            "cluster": "sparks",
            "at": 1_700_000_000_000u64,
            "nodes": {
                "spark-1": {
                    "reachable": true,
                    "memory_total": 128_000_000_000u64,
                    "memory_free": 40_000_000_000u64,
                    "host": {
                        "cpu_pct": 25.0,
                        "cpu_temp_c": 62.5,
                        "host_power_w": 32.0,
                        "rdma_rx_bps": 1000000.0,
                        "rdma_tx_bps": 2000000.0,
                        "rdma_links": [
                            {
                                "port": "rocep1s0f0:1",
                                "state": "ACTIVE",
                                "active": true,
                                "rate_gbps": 200.0,
                                "errors": { "port_rcv_errors": 4, "roce_adp_retrans": 12 },
                                "errors_delta": { "port_rcv_errors": 2, "roce_adp_retrans": 5 }
                            }
                        ]
                    },
                    "gpus": [
                        {
                            "index": 0,
                            "utilization": 80.0,
                            "temperature": 71.0,
                            "power_w": 68.5,
                            "power_limit_w": 85.0,
                            "clock_mhz": 2340,
                            "memory_total": 128_000_000_000u64,
                            "memory_free": 40_000_000_000u64,
                            "throttle": ["SW-THERM"]
                        }
                    ]
                },
                "spark-0": {
                    "reachable": false,
                    "memory_total": 128_000_000_000u64,
                    "memory_free": 120_000_000_000u64,
                    "gpus": []
                }
            },
            "groups": {
                "ds4": {
                    "running": true,
                    "serving": true,
                    "uptime_seconds": 3600,
                    "model": "DeepSeek-V4\"test",
                    "latest": {
                        "prefill_tps": 1200.0,
                        "generation_tps": 123.5,
                        "reused_tps": 45.0,
                        "active": 2,
                        "pending": 1,
                        "completed": 500,
                        "failed": 3,
                        "kv_total_tokens": 6540000,
                        "kv_free_tokens": 1720000,
                        "kv_cached_tokens": 4610000,
                        "first_response_median_seconds": 0.42
                    },
                    "detail": {
                        "step_ms": 40.5,
                        "cache_hit_rate": 0.984,
                        "mtp_accept_rate": 0.554,
                        "mean_toks_per_step": 3.02,
                        "engram": {
                            "row_cache_hit_rate": 0.736,
                            "gathers_per_sec": 49.9,
                            "disk_read_bps": 2097152.0
                        },
                        "kv_codec": {
                            "compression_ratio": 2.5
                        }
                    }
                }
            }
        });
        let ups = json!({
            "enabled": true,
            "ups_name": "cyberpower",
            "connection_state": "ok",
            "on_line": true,
            "on_battery": false,
            "low_battery": false,
            "battery_charge": 100,
            "battery_runtime_secs": 3600,
            "load_pct": 18,
            "estimated_load_w": 180,
            "input_voltage": 121.5,
            "output_voltage": 121.5
        });

        let text = render_cluster_prometheus(&live, Some(&ups), true);
        let mut seen_types = std::collections::HashSet::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let fam = rest.split_whitespace().next().unwrap();
                assert!(
                    seen_types.insert(fam.to_owned()),
                    "duplicate # TYPE for {fam}"
                );
            }
        }
        assert!(text.contains("chaldea_cluster_metrics_stream_up 1\n"));
        assert!(text.contains("chaldea_cluster_last_sample_timestamp_seconds 1700000000\n"));
        assert!(text.contains("chaldea_cluster_nodes_total 2\n"));
        assert!(text.contains("chaldea_cluster_nodes_reachable 1\n"));
        assert!(text.contains("chaldea_cluster_node_reachable{node=\"spark-0\"} 0\n"));
        assert!(!text.contains("chaldea_cluster_node_memory_total_bytes{node=\"spark-0\"}"));
        assert!(
            text.contains("chaldea_cluster_node_cpu_utilization_ratio{node=\"spark-1\"} 0.25\n")
        );
        assert!(
            text.contains(
                "chaldea_cluster_gpu_utilization_ratio{node=\"spark-1\",gpu=\"0\"} 0.8\n"
            )
        );
        assert!(text.contains("chaldea_cluster_gpu_throttled{node=\"spark-1\",gpu=\"0\"} 1\n"));
        assert!(
            text.contains(
                "chaldea_cluster_rdma_link_up{node=\"spark-1\",port=\"rocep1s0f0:1\"} 1\n"
            )
        );
        assert!(text.contains("chaldea_cluster_rdma_errors_total{node=\"spark-1\",port=\"rocep1s0f0:1\",counter=\"port_rcv_errors\"} 4\n"));
        assert!(text.contains("chaldea_cluster_rdma_errors_delta_5m{node=\"spark-1\",port=\"rocep1s0f0:1\",category=\"physical\"} 2\n"));
        assert!(text.contains("chaldea_cluster_rdma_errors_delta_5m{node=\"spark-1\",port=\"rocep1s0f0:1\",category=\"congestion\"} 5\n"));
        assert!(text.contains("chaldea_cluster_group_generation_tokens_per_second{group=\"ds4\",model=\"DeepSeek-V4\\\"test\"} 123.5\n"));
        assert!(text.contains("chaldea_cluster_group_mtp_tokens_per_step{group=\"ds4\",model=\"DeepSeek-V4\\\"test\"} 3.02\n"));
        assert!(text.contains("chaldea_cluster_group_engram_hit_ratio{group=\"ds4\",model=\"DeepSeek-V4\\\"test\"} 0.736\n"));
        assert!(text.contains("chaldea_cluster_group_kv_codec_compression_ratio{group=\"ds4\",model=\"DeepSeek-V4\\\"test\"} 2.5\n"));
        assert!(text.contains("chaldea_cluster_ups_online{ups=\"cyberpower\"} 1\n"));
        assert!(text.contains("chaldea_cluster_ups_battery_charge_ratio{ups=\"cyberpower\"} 1\n"));
        assert!(
            text.contains("chaldea_cluster_ups_estimated_load_watts{ups=\"cyberpower\"} 180\n")
        );

        let (scalars, labeled) = crate::prom::parse_prometheus(&text);
        assert_eq!(scalars.get("chaldea_cluster_nodes_total"), Some(&2.0));
        assert!(labeled.contains_key("chaldea_cluster_gpu_utilization_ratio"));
        assert!(labeled.contains_key("chaldea_cluster_rdma_errors_total"));
    }

    #[test]
    fn cluster_prometheus_omits_stale_series_for_offline_nodes_stopped_groups_and_stale_ups() {
        let live = json!({
            "at": 1_700_000_000_000u64,
            "nodes": {
                "spark-idle": {
                    "reachable": true,
                    "gpus": [
                        { "utilization": 1.0, "throttle": ["GPU-IDLE"] },
                        { "utilization": 42.0, "throttle": [] },
                        { "index": 0, "utilization": 55.0, "throttle": [] }
                    ]
                },
                "spark-down": {
                    "reachable": false,
                    "memory_total": 128_000_000_000u64,
                    "host": { "cpu_pct": 99.0 },
                    "gpus": [{ "index": 0, "temperature": 88.0 }]
                }
            },
            "groups": {
                "stopped-g": {
                    "running": false,
                    "serving": false,
                    "uptime_seconds": 999,
                    "model": "old-model",
                    "latest": { "generation_tps": 77.0, "completed": 42 },
                    "detail": { "step_ms": 20.0 }
                },
                "active-no-detail": {
                    "running": true,
                    "serving": true,
                    "model": "mtp-model",
                    "latest": {
                        "accept_rate": 0.625,
                        "mean_toks_per_step": 2.48,
                        "completed": -5,
                        "failed": 1
                    }
                },
                "legacy-acceptance-only": {
                    "running": true,
                    "serving": true,
                    "model": "legacy-mtp",
                    "latest": { "acceptance": 1.48 }
                }
            }
        });
        let stale_ups = json!({
            "enabled": true,
            "ups_name": "cyberpower",
            "connection_state": "stale",
            "on_line": true,
            "battery_charge": 100
        });

        let text = render_cluster_prometheus(&live, Some(&stale_ups), false);
        assert!(text.contains("chaldea_cluster_metrics_stream_up 0\n"));
        // Idle-only GPU throttle at <5% util reports 0; missing indices use positional 0, 1;
        // duplicate explicit index 0 is disambiguated instead of silently dropped.
        assert!(text.contains("chaldea_cluster_gpu_throttled{node=\"spark-idle\",gpu=\"0\"} 0\n"));
        assert!(text.contains(
            "chaldea_cluster_gpu_utilization_ratio{node=\"spark-idle\",gpu=\"1\"} 0.42\n"
        ));
        assert!(text.contains(
            "chaldea_cluster_gpu_utilization_ratio{node=\"spark-idle\",gpu=\"0#2\"} 0.55\n"
        ));
        // Offline node only reports reachable=0.
        assert!(text.contains("chaldea_cluster_node_reachable{node=\"spark-down\"} 0\n"));
        assert!(!text.contains("node=\"spark-down\",gpu="));
        assert!(!text.contains("chaldea_cluster_node_cpu_utilization_ratio{node=\"spark-down\"}"));
        // Stopped group only reports running=0 / serving=0 (keyed solely by `group`).
        assert!(text.contains("chaldea_cluster_group_running{group=\"stopped-g\"} 0\n"));
        assert!(text.contains("chaldea_cluster_group_serving{group=\"stopped-g\"} 0\n"));
        assert!(
            !text
                .contains("chaldea_cluster_group_generation_tokens_per_second{group=\"stopped-g\"")
        );
        assert!(!text.contains("chaldea_cluster_group_uptime_seconds{group=\"stopped-g\""));
        // Running group without detail falls back to latest.accept_rate & latest.mean_toks_per_step
        // and drops negative counters; legacy mean-accepted-per-round `acceptance` (>1) is NOT
        // emitted as the 0..1 `mtp_accept_ratio`.
        assert!(text.contains("chaldea_cluster_group_mtp_accept_ratio{group=\"active-no-detail\",model=\"mtp-model\"} 0.625\n"));
        assert!(text.contains("chaldea_cluster_group_mtp_tokens_per_step{group=\"active-no-detail\",model=\"mtp-model\"} 2.48\n"));
        assert!(
            !text.contains(
                "chaldea_cluster_group_mtp_accept_ratio{group=\"legacy-acceptance-only\""
            )
        );
        assert!(!text.contains("chaldea_cluster_group_completed_requests_total"));
        assert!(text.contains("chaldea_cluster_group_failed_requests_total{group=\"active-no-detail\",model=\"mtp-model\"} 1\n"));
        // Stale UPS reports reachable=0 and data_stale=1, omitting cached on_line / battery_charge.
        assert!(text.contains("chaldea_cluster_ups_reachable{ups=\"cyberpower\"} 0\n"));
        assert!(text.contains("chaldea_cluster_ups_data_stale{ups=\"cyberpower\"} 1\n"));
        assert!(!text.contains("chaldea_cluster_ups_online"));
        assert!(!text.contains("chaldea_cluster_ups_battery_charge_ratio"));
    }

    #[test]
    fn cluster_prometheus_reads_real_store_gpu_clock_mhz() {
        let store = crate::metrics::Store::new();
        store.ingest(&crate::flare::Sample {
            cluster: "sparks".into(),
            at: 1_900_000_000_000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![crate::flare::Gpu {
                    index: 0,
                    name: "NVIDIA GB10".into(),
                    revision: "gb10".into(),
                    memory_total: 128_000_000_000,
                    memory_free: 64_000_000_000,
                    utilization: Some(50),
                    memory_utilization: Some(40),
                    temperature: Some(62),
                    clock_mhz: Some(2415),
                    group: None,
                    integrated: Some(true),
                }],
                groups: vec![],
                agent: None,
            }],
        });
        let text = render_cluster_prometheus(&store.live(), None, true);
        assert!(
            text.contains("chaldea_cluster_gpu_clock_sm_mhz{node=\"spark-0\",gpu=\"0\"} 2415\n"),
            "expected real Store GpuReading.clock_mhz to render in Prometheus:\n{text}"
        );
    }

    #[test]
    fn cluster_prometheus_exports_v077_request_metrics_and_omits_zero_count_histograms() {
        let live = json!({
            "cluster": "sparks",
            "at": 1_700_000_000_000u64,
            "nodes": {},
            "groups": {
                "qwen38": {
                    "running": true,
                    "serving": true,
                    "model": "Qwen3.8-Flash",
                    "detail": {
                        "request_metrics": {
                            "ttft_seconds": {
                                "count": 10,
                                "sum": 3.5,
                                "mean": 0.35,
                                "p50": 0.3,
                                "p95": 0.875,
                                "p99": 0.98
                            },
                            "queue_seconds": {
                                "count": 0,
                                "sum": 0.0
                            },
                            "prompt_tokens": {
                                "count": 10,
                                "sum": 20000.0,
                                "p50": 1500.0
                            },
                            "output_limited_total": 3,
                            "cache_lookup_tokens_total": 10000,
                            "cache_reused_tokens_total": 7500,
                            "prefix_cache_token_hit_rate": 0.75,
                            "parked_requests": 2,
                            "admission_rejections": {
                                "http_slots": 4,
                                "request_queue": 1
                            },
                            "admission_rejections_total": 5
                        }
                    }
                }
            }
        });
        let text = render_cluster_prometheus(&live, None, true);
        assert!(text.contains("chaldea_flare_request_ttft_seconds_count{group=\"qwen38\"} 10\n"));
        assert!(text.contains("chaldea_flare_request_ttft_seconds_sum{group=\"qwen38\"} 3.5\n"));
        assert!(text.contains("chaldea_flare_request_ttft_seconds_p50{group=\"qwen38\"} 0.3\n"));
        assert!(text.contains("chaldea_flare_request_ttft_seconds_p95{group=\"qwen38\"} 0.875\n"));
        assert!(text.contains("chaldea_flare_request_ttft_seconds_p99{group=\"qwen38\"} 0.98\n"));
        assert!(text.contains("chaldea_flare_request_prompt_tokens_count{group=\"qwen38\"} 10\n"));
        assert!(text.contains("chaldea_flare_request_prompt_tokens_p50{group=\"qwen38\"} 1500\n"));
        assert!(!text.contains("chaldea_flare_request_prompt_tokens_p95"));
        // Zero-count histogram omitted.
        assert!(!text.contains("chaldea_flare_request_queue_seconds_count"));
        assert!(text.contains("chaldea_flare_requests_output_limited_total{group=\"qwen38\"} 3\n"));
        assert!(text.contains("chaldea_flare_cache_lookup_tokens_total{group=\"qwen38\"} 10000\n"));
        assert!(text.contains("chaldea_flare_cache_reused_tokens_total{group=\"qwen38\"} 7500\n"));
        assert!(
            text.contains("chaldea_flare_prefix_cache_token_hit_rate{group=\"qwen38\"} 0.75\n")
        );
        assert!(text.contains("chaldea_flare_parked_requests{group=\"qwen38\"} 2\n"));
        assert!(text.contains(
            "chaldea_flare_admission_rejections_total{group=\"qwen38\",reason=\"http_slots\"} 4\n"
        ));
        assert!(text.contains(
            "chaldea_flare_admission_rejections_total{group=\"qwen38\",reason=\"request_queue\"} 1\n"
        ));
    }

    #[test]
    fn cluster_prometheus_emits_host_cache_reused_zero_baseline_and_omits_pre_v081() {
        let live = json!({
            "cluster": "sparks",
            "at": 1_700_000_000_000u64,
            "nodes": {},
            "groups": {
                // v0.8.1 with lookups > 0 and reused = 0 (omitted in serialized JSON via skip_serializing_if).
                "v081-zero-hits": {
                    "running": true,
                    "serving": true,
                    "model": "GLM-5.3",
                    "detail": {
                        "request_metrics": {
                            "host_cache_lookup_tokens_total": 4096,
                            "host_cache_token_hit_rate": 0.0
                        }
                    }
                },
                // v0.8.1 with non-zero reused tokens.
                "v081-with-hits": {
                    "running": true,
                    "serving": true,
                    "model": "GLM-5.3",
                    "detail": {
                        "request_metrics": {
                            "host_cache_lookup_tokens_total": 8000,
                            "host_cache_reused_tokens_total": 2000,
                            "host_cache_token_hit_rate": 0.25
                        }
                    }
                },
                // Pre-v0.8.1 snapshot with zero lookup and no hit rate.
                "pre-v081": {
                    "running": true,
                    "serving": true,
                    "model": "Old-LLM",
                    "detail": {
                        "request_metrics": {
                            "cache_lookup_tokens_total": 1000,
                            "cache_reused_tokens_total": 500,
                            "prefix_cache_token_hit_rate": 0.5,
                            "host_cache_lookup_tokens_total": 0
                        }
                    }
                }
            }
        });

        let text = render_cluster_prometheus(&live, None, true);

        // Zero-hit v0.8.1 emits all 3 series, including reused=0 for clean rate() baseline.
        assert!(text.contains(
            "chaldea_flare_host_cache_lookup_tokens_total{group=\"v081-zero-hits\"} 4096\n"
        ));
        assert!(text.contains(
            "chaldea_flare_host_cache_reused_tokens_total{group=\"v081-zero-hits\"} 0\n"
        ));
        assert!(
            text.contains("chaldea_flare_host_cache_token_hit_rate{group=\"v081-zero-hits\"} 0\n")
        );

        // Non-zero hits emits all 3 series with actual counts and hit rate.
        assert!(text.contains(
            "chaldea_flare_host_cache_lookup_tokens_total{group=\"v081-with-hits\"} 8000\n"
        ));
        assert!(text.contains(
            "chaldea_flare_host_cache_reused_tokens_total{group=\"v081-with-hits\"} 2000\n"
        ));
        assert!(
            text.contains(
                "chaldea_flare_host_cache_token_hit_rate{group=\"v081-with-hits\"} 0.25\n"
            )
        );

        // Pre-v0.8.1 snapshot omits all 3 host-cache series.
        assert!(!text.contains("chaldea_flare_host_cache_lookup_tokens_total{group=\"pre-v081\"}"));
        assert!(!text.contains("chaldea_flare_host_cache_reused_tokens_total{group=\"pre-v081\"}"));
        assert!(!text.contains("chaldea_flare_host_cache_token_hit_rate{group=\"pre-v081\"}"));
    }
}
