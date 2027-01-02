//! Bounded-label Prometheus metrics registry and text-format exporter (`GET /metrics`).
//!
//! Uses only short-lived `std::sync::Mutex` critical sections (never held across `.await`)
//! and atomic counters/gauges so the inference hot path never blocks on metrics export.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

const DURATION_BUCKETS: &[f64] = &[
    0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0,
];
const TTFT_BUCKETS: &[f64] = &[
    0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
];

#[derive(Debug, Clone)]
struct HistogramState {
    bounds: &'static [f64],
    counts: Vec<u64>,
    sum: f64,
    total: u64,
}

impl HistogramState {
    fn new(bounds: &'static [f64]) -> Self {
        Self {
            bounds,
            counts: vec![0; bounds.len()],
            sum: 0.0,
            total: 0,
        }
    }

    fn observe(&mut self, value_secs: f64) {
        let v = if value_secs.is_finite() && value_secs >= 0.0 {
            value_secs
        } else {
            0.0
        };
        for (idx, &bound) in self.bounds.iter().enumerate() {
            if v <= bound {
                self.counts[idx] += 1;
            }
        }
        self.sum += v;
        self.total += 1;
    }
}

#[derive(Debug, Default)]
struct MetricMaps {
    /// `(endpoint, protocol, status_class, outcome) -> count`
    requests: BTreeMap<(&'static str, &'static str, &'static str, &'static str), u64>,
    /// `(endpoint, protocol) -> histogram`
    duration: BTreeMap<(&'static str, &'static str), HistogramState>,
    /// `(endpoint, protocol) -> histogram`
    ttft: BTreeMap<(&'static str, &'static str), HistogramState>,
    /// `(protocol, kind) -> count`
    tokens: BTreeMap<(&'static str, &'static str), u64>,
    /// `(media_kind, status_class) -> count`
    media: BTreeMap<(&'static str, &'static str), u64>,
}

/// Bounded reason label for `chaldea_gateway_admission_rejected_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AdmissionRejectionReason {
    BodyBudget,
    ConnectionLimit,
    RewriteBusy,
    TapBudget,
}

impl AdmissionRejectionReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BodyBudget => "body_budget",
            Self::ConnectionLimit => "connection_limit",
            Self::RewriteBusy => "rewrite_busy",
            Self::TapBudget => "tap_budget",
        }
    }
}

/// Bounded reason label for `chaldea_gateway_malformed_requests_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum MalformedRequestReason {
    MultipartFraming,
    JsonInvalid,
    ProtoInvalid,
}

impl MalformedRequestReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MultipartFraming => "multipart_framing",
            Self::JsonInvalid => "json_invalid",
            Self::ProtoInvalid => "proto_invalid",
        }
    }
}

/// Process-wide Prometheus metrics registry for `chaldea-gateway`.
#[derive(Debug, Default)]
pub struct GatewayMetrics {
    maps: Mutex<MetricMaps>,
    active_streams: AtomicI64,
    active_connections: AtomicI64,
    rewrite_in_flight: AtomicI64,
    body_budget_used_bytes: AtomicU64,
    body_budget_limit_bytes: AtomicU64,
    parse_fallbacks_total: AtomicU64,
    admission_rejected_body_budget: AtomicU64,
    admission_rejected_connection_limit: AtomicU64,
    admission_rejected_rewrite_busy: AtomicU64,
    admission_rejected_tap_budget: AtomicU64,
    malformed_multipart_framing: AtomicU64,
    malformed_json_invalid: AtomicU64,
    malformed_proto_invalid: AtomicU64,
}

impl GatewayMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inc_active_streams(&self) {
        self.active_streams.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_active_streams(&self) {
        self.active_streams.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn active_streams(&self) -> i64 {
        self.active_streams.load(Ordering::Relaxed).max(0)
    }

    pub fn inc_active_connections(&self) {
        self.active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_active_connections(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn active_connections(&self) -> i64 {
        self.active_connections.load(Ordering::Relaxed).max(0)
    }

    pub fn inc_rewrite_in_flight(&self) {
        self.rewrite_in_flight.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_rewrite_in_flight(&self) {
        self.rewrite_in_flight.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn rewrite_in_flight(&self) -> i64 {
        self.rewrite_in_flight.load(Ordering::Relaxed).max(0)
    }

    pub fn set_body_budget_limit_bytes(&self, bytes: u64) {
        self.body_budget_limit_bytes.store(bytes, Ordering::Relaxed);
    }

    pub fn body_budget_limit_bytes(&self) -> u64 {
        self.body_budget_limit_bytes.load(Ordering::Relaxed)
    }

    pub fn add_body_budget_used_bytes(&self, bytes: u64) {
        self.body_budget_used_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn sub_body_budget_used_bytes(&self, bytes: u64) {
        self.body_budget_used_bytes
            .fetch_sub(bytes, Ordering::Relaxed);
    }

    pub fn body_budget_used_bytes(&self) -> u64 {
        self.body_budget_used_bytes.load(Ordering::Relaxed)
    }

    pub fn inc_admission_rejected(&self, reason: AdmissionRejectionReason) {
        match reason {
            AdmissionRejectionReason::BodyBudget => &self.admission_rejected_body_budget,
            AdmissionRejectionReason::ConnectionLimit => &self.admission_rejected_connection_limit,
            AdmissionRejectionReason::RewriteBusy => &self.admission_rejected_rewrite_busy,
            AdmissionRejectionReason::TapBudget => &self.admission_rejected_tap_budget,
        }
        .fetch_add(1, Ordering::Relaxed);
    }

    pub fn admission_rejected(&self, reason: AdmissionRejectionReason) -> u64 {
        match reason {
            AdmissionRejectionReason::BodyBudget => &self.admission_rejected_body_budget,
            AdmissionRejectionReason::ConnectionLimit => &self.admission_rejected_connection_limit,
            AdmissionRejectionReason::RewriteBusy => &self.admission_rejected_rewrite_busy,
            AdmissionRejectionReason::TapBudget => &self.admission_rejected_tap_budget,
        }
        .load(Ordering::Relaxed)
    }

    pub fn inc_malformed_requests(&self, reason: MalformedRequestReason) {
        match reason {
            MalformedRequestReason::MultipartFraming => &self.malformed_multipart_framing,
            MalformedRequestReason::JsonInvalid => &self.malformed_json_invalid,
            MalformedRequestReason::ProtoInvalid => &self.malformed_proto_invalid,
        }
        .fetch_add(1, Ordering::Relaxed);
    }

    pub fn malformed_requests(&self, reason: MalformedRequestReason) -> u64 {
        match reason {
            MalformedRequestReason::MultipartFraming => &self.malformed_multipart_framing,
            MalformedRequestReason::JsonInvalid => &self.malformed_json_invalid,
            MalformedRequestReason::ProtoInvalid => &self.malformed_proto_invalid,
        }
        .load(Ordering::Relaxed)
    }

    pub fn inc_parse_fallbacks(&self) {
        self.parse_fallbacks_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn parse_fallbacks_total(&self) -> u64 {
        self.parse_fallbacks_total.load(Ordering::Relaxed)
    }

    pub fn record_request(
        &self,
        endpoint: &'static str,
        protocol: &'static str,
        status_class: &'static str,
        outcome: &'static str,
    ) {
        let mut guard = self.maps.lock().unwrap_or_else(|e| e.into_inner());
        *guard
            .requests
            .entry((endpoint, protocol, status_class, outcome))
            .or_insert(0) += 1;
    }

    /// Record request counter, duration/TTFT histograms, token counters, and media
    /// counter for one completed request under a single lock acquisition with zero
    /// heap key allocations.
    #[allow(clippy::too_many_arguments)]
    pub fn record_completed(
        &self,
        endpoint: &'static str,
        protocol: &'static str,
        status: u16,
        has_error: bool,
        duration_ms: i64,
        ttft_ms: Option<i64>,
        prompt_tokens: Option<i64>,
        completion_tokens: Option<i64>,
        cached_tokens: Option<i64>,
        reasoning_tokens: Option<i64>,
        media_kind: Option<&'static str>,
    ) {
        let status_class = if protocol == "continuations" {
            if has_error || status >= 400 {
                "grpc_err"
            } else {
                "grpc_ok"
            }
        } else {
            http_status_class(status)
        };
        let outcome = if has_error || status >= 400 {
            "error"
        } else {
            "ok"
        };
        let duration_secs = (duration_ms.max(0) as f64) / 1000.0;

        let mut guard = self.maps.lock().unwrap_or_else(|e| e.into_inner());
        *guard
            .requests
            .entry((endpoint, protocol, status_class, outcome))
            .or_insert(0) += 1;
        guard
            .duration
            .entry((endpoint, protocol))
            .or_insert_with(|| HistogramState::new(DURATION_BUCKETS))
            .observe(duration_secs);
        if let Some(ttft) = ttft_ms {
            let ttft_secs = (ttft.max(0) as f64) / 1000.0;
            guard
                .ttft
                .entry((endpoint, protocol))
                .or_insert_with(|| HistogramState::new(TTFT_BUCKETS))
                .observe(ttft_secs);
        }
        for (kind, val) in [
            ("prompt", prompt_tokens),
            ("completion", completion_tokens),
            ("cached", cached_tokens),
            ("reasoning", reasoning_tokens),
        ] {
            if let Some(n) = val
                && n > 0
            {
                *guard.tokens.entry((protocol, kind)).or_insert(0) += n as u64;
            }
        }
        if let Some(mk) = media_kind {
            *guard
                .media
                .entry((mk, http_status_class(status)))
                .or_insert(0) += 1;
        }
    }

    /// Render all metrics in Prometheus text exposition format 0.0.4.
    pub fn render_prometheus(&self, log_dropped_total: u64, store_errors_total: u64) -> String {
        let mut out = String::with_capacity(4096);
        let guard = self.maps.lock().unwrap_or_else(|e| e.into_inner());

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_requests_total Total HTTP and gRPC requests handled by the inference gateway."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_requests_total counter");
        for ((endpoint, protocol, status_class, outcome), count) in &guard.requests {
            let _ = writeln!(
                out,
                "chaldea_gateway_requests_total{{endpoint=\"{}\",protocol=\"{}\",status_class=\"{}\",outcome=\"{}\"}} {}",
                escape_label(endpoint),
                escape_label(protocol),
                escape_label(status_class),
                escape_label(outcome),
                count
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_request_duration_seconds End-to-end request duration in seconds."
        );
        let _ = writeln!(
            out,
            "# TYPE chaldea_gateway_request_duration_seconds histogram"
        );
        for ((endpoint, protocol), hist) in &guard.duration {
            render_histogram(
                &mut out,
                "chaldea_gateway_request_duration_seconds",
                endpoint,
                protocol,
                hist,
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_ttft_seconds Time to first token in seconds."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_ttft_seconds histogram");
        for ((endpoint, protocol), hist) in &guard.ttft {
            render_histogram(
                &mut out,
                "chaldea_gateway_ttft_seconds",
                endpoint,
                protocol,
                hist,
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_tokens_total Total tokens accounted across inference protocols."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_tokens_total counter");
        for ((protocol, kind), count) in &guard.tokens {
            let _ = writeln!(
                out,
                "chaldea_gateway_tokens_total{{protocol=\"{}\",kind=\"{}\"}} {}",
                escape_label(protocol),
                escape_label(kind),
                count
            );
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_media_requests_total Total media requests by media kind and status class."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_media_requests_total counter");
        for ((media_kind, status_class), count) in &guard.media {
            let _ = writeln!(
                out,
                "chaldea_gateway_media_requests_total{{media_kind=\"{}\",status_class=\"{}\"}} {}",
                escape_label(media_kind),
                escape_label(status_class),
                count
            );
        }

        drop(guard);

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_active_streams Currently active streaming HTTP and gRPC responses."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_active_streams gauge");
        let _ = writeln!(
            out,
            "chaldea_gateway_active_streams {}",
            self.active_streams()
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_active_connections Currently active TCP connections on the inference proxy listener."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_active_connections gauge");
        let _ = writeln!(
            out,
            "chaldea_gateway_active_connections {}",
            self.active_connections()
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_rewrite_in_flight Currently executing offloaded body-rewrite tasks."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_rewrite_in_flight gauge");
        let _ = writeln!(
            out,
            "chaldea_gateway_rewrite_in_flight {}",
            self.rewrite_in_flight()
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_body_budget_used_bytes Currently reserved bytes in the global buffered-body memory budget."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_body_budget_used_bytes gauge");
        let _ = writeln!(
            out,
            "chaldea_gateway_body_budget_used_bytes {}",
            self.body_budget_used_bytes()
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_body_budget_limit_bytes Configured global buffered-body memory budget limit in bytes."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_body_budget_limit_bytes gauge");
        let _ = writeln!(
            out,
            "chaldea_gateway_body_budget_limit_bytes {}",
            self.body_budget_limit_bytes()
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_admission_rejected_total Total requests, connections, or taps rejected or skipped by admission controls."
        );
        let _ = writeln!(
            out,
            "# TYPE chaldea_gateway_admission_rejected_total counter"
        );
        for reason in [
            AdmissionRejectionReason::BodyBudget,
            AdmissionRejectionReason::ConnectionLimit,
            AdmissionRejectionReason::RewriteBusy,
            AdmissionRejectionReason::TapBudget,
        ] {
            let count = self.admission_rejected(reason);
            if count > 0 {
                let _ = writeln!(
                    out,
                    "chaldea_gateway_admission_rejected_total{{reason=\"{}\"}} {count}",
                    reason.as_str()
                );
            }
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_malformed_requests_total Total malformed client requests rejected or detected."
        );
        let _ = writeln!(
            out,
            "# TYPE chaldea_gateway_malformed_requests_total counter"
        );
        for reason in [
            MalformedRequestReason::MultipartFraming,
            MalformedRequestReason::JsonInvalid,
            MalformedRequestReason::ProtoInvalid,
        ] {
            let count = self.malformed_requests(reason);
            if count > 0 {
                let _ = writeln!(
                    out,
                    "chaldea_gateway_malformed_requests_total{{reason=\"{}\"}} {count}",
                    reason.as_str()
                );
            }
        }

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_log_dropped_total Request log events dropped due to bounded queue backpressure."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_log_dropped_total counter");
        let _ = writeln!(out, "chaldea_gateway_log_dropped_total {log_dropped_total}");

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_store_errors_total SQLite storage write or maintenance errors."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_store_errors_total counter");
        let _ = writeln!(
            out,
            "chaldea_gateway_store_errors_total {store_errors_total}"
        );

        let _ = writeln!(
            out,
            "# HELP chaldea_gateway_parse_fallbacks_total Streaming or JSON response parse fallbacks and spills."
        );
        let _ = writeln!(out, "# TYPE chaldea_gateway_parse_fallbacks_total counter");
        let _ = writeln!(
            out,
            "chaldea_gateway_parse_fallbacks_total {}",
            self.parse_fallbacks_total()
        );

        out
    }
}

fn render_histogram(
    out: &mut String,
    name: &str,
    endpoint: &str,
    protocol: &str,
    hist: &HistogramState,
) {
    let ep = escape_label(endpoint);
    let pr = escape_label(protocol);
    for (idx, &bound) in hist.bounds.iter().enumerate() {
        let _ = writeln!(
            out,
            "{name}_bucket{{endpoint=\"{ep}\",protocol=\"{pr}\",le=\"{bound}\"}} {}",
            hist.counts[idx]
        );
    }
    let _ = writeln!(
        out,
        "{name}_bucket{{endpoint=\"{ep}\",protocol=\"{pr}\",le=\"+Inf\"}} {}",
        hist.total
    );
    let _ = writeln!(
        out,
        "{name}_sum{{endpoint=\"{ep}\",protocol=\"{pr}\"}} {:.6}",
        hist.sum
    );
    let _ = writeln!(
        out,
        "{name}_count{{endpoint=\"{ep}\",protocol=\"{pr}\"}} {}",
        hist.total
    );
}

fn escape_label(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}

pub fn http_status_class(status: u16) -> &'static str {
    match status {
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        500..=599 => "5xx",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_all_expected_prometheus_families() {
        let m = GatewayMetrics::new();
        m.inc_active_streams();
        m.inc_active_connections();
        m.inc_rewrite_in_flight();
        m.set_body_budget_limit_bytes(1_048_576);
        m.add_body_budget_used_bytes(65_536);
        m.inc_admission_rejected(AdmissionRejectionReason::BodyBudget);
        m.inc_admission_rejected(AdmissionRejectionReason::ConnectionLimit);
        m.inc_admission_rejected(AdmissionRejectionReason::RewriteBusy);
        m.inc_admission_rejected(AdmissionRejectionReason::TapBudget);
        m.inc_malformed_requests(MalformedRequestReason::MultipartFraming);
        m.inc_malformed_requests(MalformedRequestReason::JsonInvalid);
        m.inc_malformed_requests(MalformedRequestReason::ProtoInvalid);
        m.inc_parse_fallbacks();
        m.record_completed(
            "/v1/chat/completions",
            "openai",
            200,
            false,
            250,
            Some(45),
            Some(100),
            Some(40),
            Some(80),
            Some(10),
            Some("video"),
        );
        m.record_request("/not_found", "other", "4xx", "not_found");

        let text = m.render_prometheus(3, 1);
        assert!(text.contains(
            "chaldea_gateway_requests_total{endpoint=\"/v1/chat/completions\",protocol=\"openai\",status_class=\"2xx\",outcome=\"ok\"} 1"
        ));
        assert!(text.contains(
            "chaldea_gateway_requests_total{endpoint=\"/not_found\",protocol=\"other\",status_class=\"4xx\",outcome=\"not_found\"} 1"
        ));
        assert!(text.contains(
            "chaldea_gateway_request_duration_seconds_count{endpoint=\"/v1/chat/completions\",protocol=\"openai\"} 1"
        ));
        assert!(text.contains(
            "chaldea_gateway_ttft_seconds_count{endpoint=\"/v1/chat/completions\",protocol=\"openai\"} 1"
        ));
        assert!(
            text.contains("chaldea_gateway_tokens_total{protocol=\"openai\",kind=\"cached\"} 80")
        );
        assert!(text.contains(
            "chaldea_gateway_media_requests_total{media_kind=\"video\",status_class=\"2xx\"} 1"
        ));
        assert!(text.contains("chaldea_gateway_active_streams 1"));
        assert!(text.contains("chaldea_gateway_active_connections 1"));
        assert!(text.contains("chaldea_gateway_rewrite_in_flight 1"));
        assert!(text.contains("chaldea_gateway_body_budget_used_bytes 65536"));
        assert!(text.contains("chaldea_gateway_body_budget_limit_bytes 1048576"));
        assert!(
            text.contains("chaldea_gateway_admission_rejected_total{reason=\"body_budget\"} 1")
        );
        assert!(
            text.contains(
                "chaldea_gateway_admission_rejected_total{reason=\"connection_limit\"} 1"
            )
        );
        assert!(
            text.contains("chaldea_gateway_admission_rejected_total{reason=\"rewrite_busy\"} 1")
        );
        assert!(text.contains("chaldea_gateway_admission_rejected_total{reason=\"tap_budget\"} 1"));
        assert!(
            text.contains(
                "chaldea_gateway_malformed_requests_total{reason=\"multipart_framing\"} 1"
            )
        );
        assert!(
            text.contains("chaldea_gateway_malformed_requests_total{reason=\"json_invalid\"} 1")
        );
        assert!(
            text.contains("chaldea_gateway_malformed_requests_total{reason=\"proto_invalid\"} 1")
        );
        assert!(text.contains("chaldea_gateway_log_dropped_total 3"));
        assert!(text.contains("chaldea_gateway_store_errors_total 1"));
        assert!(text.contains("chaldea_gateway_parse_fallbacks_total 1"));
    }
}
