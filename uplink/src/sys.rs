//! Host telemetry collected directly from Linux `/proc` and `/sys/class/hwmon`.
//!
//! Derived from `corona` (https://github.com/original-el8/corona)
//! Copyright 2026 Jason Cook
//! Licensed under the Apache License, Version 2.0 (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: added serde serialization for Uplink API responses.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// Rolling window over which ConnectX-7 RDMA error deltas are accumulated for active alerts.
pub const RDMA_ERROR_WINDOW: Duration = Duration::from_secs(300);
const MAX_RDMA_HISTORY_SAMPLES: usize = 360;

use crate::util::now_millis;

#[derive(Clone, Copy, Debug, Default)]
pub struct CpuTicks {
    pub idle: u64,
    pub total: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IoCounters {
    pub net_rx_bytes: u64,
    pub net_tx_bytes: u64,
    pub rdma_rx_bytes: Option<u64>,
    pub rdma_tx_bytes: Option<u64>,
    pub disk_read_bytes: u64,
    pub disk_write_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct IoRates {
    pub net_rx_bps: Option<f64>,
    pub net_tx_bps: Option<f64>,
    pub rdma_rx_bps: Option<f64>,
    pub rdma_tx_bps: Option<f64>,
    pub disk_read_bps: Option<f64>,
    pub disk_write_bps: Option<f64>,
}

/// Hardware error & RoCE retransmission counters for an InfiniBand / ConnectX-7 RDMA port.
///
/// Read from `/sys/class/infiniband/<dev>/ports/<n>/counters/` (standard IB port error counters)
/// and `/sys/class/infiniband/<dev>/ports/<n>/hw_counters/` (ConnectX-7 / mlx5 RoCE counters).
/// Only counters actually exposed by the driver are populated (`None` when absent on that NIC).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RdmaErrorCounters {
    /// Standard IB `counters/port_rcv_errors` (corrupted / malformed incoming packets).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port_rcv_errors: Option<u64>,
    /// Standard IB `counters/port_xmit_discards` (outbound packets dropped due to congestion/link).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port_xmit_discards: Option<u64>,
    /// Standard IB `counters/link_downed` (number of times the port dropped out of ACTIVE).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link_downed: Option<u64>,
    /// Standard IB `counters/symbol_error` (physical-layer symbol/cable errors).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symbol_error: Option<u64>,
    /// Standard IB `counters/local_link_integrity_errors` (local physical link integrity faults).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_link_integrity_errors: Option<u64>,
    /// ConnectX-7 `hw_counters/out_of_sequence` (RoCE out-of-order packets received).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub out_of_sequence: Option<u64>,
    /// ConnectX-7 `hw_counters/packet_seq_err` (RoCE responder/requester sequence errors).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub packet_seq_err: Option<u64>,
    /// ConnectX-7 `hw_counters/roce_adp_retrans` (RoCE adaptive retransmissions).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roce_adp_retrans: Option<u64>,
}

impl RdmaErrorCounters {
    /// True when none of the tracked counters were exposed by the driver.
    pub fn is_empty(&self) -> bool {
        self.port_rcv_errors.is_none()
            && self.port_xmit_discards.is_none()
            && self.link_downed.is_none()
            && self.symbol_error.is_none()
            && self.local_link_integrity_errors.is_none()
            && self.out_of_sequence.is_none()
            && self.packet_seq_err.is_none()
            && self.roce_adp_retrans.is_none()
    }

    /// Physical / link-layer error sum (`port_rcv_errors`, `link_downed`, `symbol_error`,
    /// `local_link_integrity_errors`). Excludes `port_xmit_discards` (congestion/backpressure).
    pub fn physical_errors(&self) -> u64 {
        [
            self.port_rcv_errors,
            self.link_downed,
            self.symbol_error,
            self.local_link_integrity_errors,
        ]
        .into_iter()
        .flatten()
        .fold(0u64, u64::saturating_add)
    }

    /// Congestion & RoCE retransmission error sum (`port_xmit_discards`, `out_of_sequence`,
    /// `packet_seq_err`, `roce_adp_retrans`).
    pub fn congestion_errors(&self) -> u64 {
        [
            self.port_xmit_discards,
            self.out_of_sequence,
            self.packet_seq_err,
            self.roce_adp_retrans,
        ]
        .into_iter()
        .flatten()
        .fold(0u64, u64::saturating_add)
    }

    /// Total hardware & RoCE error count across all exposed counters.
    #[cfg(test)]
    pub fn total_errors(&self) -> u64 {
        self.physical_errors()
            .saturating_add(self.congestion_errors())
    }

    /// Saturating per-counter delta (`self - baseline`) for every counter exposed in both samples.
    pub fn delta_since(&self, baseline: &Self) -> Self {
        let diff = |cur: Option<u64>, base: Option<u64>| match (cur, base) {
            (Some(c), Some(b)) => Some(c.saturating_sub(b)),
            (Some(_), None) => Some(0),
            (None, _) => None,
        };
        Self {
            port_rcv_errors: diff(self.port_rcv_errors, baseline.port_rcv_errors),
            port_xmit_discards: diff(self.port_xmit_discards, baseline.port_xmit_discards),
            link_downed: diff(self.link_downed, baseline.link_downed),
            symbol_error: diff(self.symbol_error, baseline.symbol_error),
            local_link_integrity_errors: diff(
                self.local_link_integrity_errors,
                baseline.local_link_integrity_errors,
            ),
            out_of_sequence: diff(self.out_of_sequence, baseline.out_of_sequence),
            packet_seq_err: diff(self.packet_seq_err, baseline.packet_seq_err),
            roce_adp_retrans: diff(self.roce_adp_retrans, baseline.roce_adp_retrans),
        }
    }

    /// Clamp historical samples for any individual counter that regressed relative to `prev`
    /// (driver reload / counter wrap) without discarding simultaneous increments on other counters.
    fn clamp_regressed_history(
        &self,
        prev: &Self,
        samples: &mut VecDeque<(Instant, RdmaErrorCounters)>,
    ) {
        macro_rules! clamp_field {
            ($field:ident) => {
                if let (Some(cur), Some(old)) = (self.$field, prev.$field)
                    && cur < old
                {
                    for (_, s) in samples.iter_mut() {
                        s.$field = Some(cur);
                    }
                }
            };
        }
        clamp_field!(port_rcv_errors);
        clamp_field!(port_xmit_discards);
        clamp_field!(link_downed);
        clamp_field!(symbol_error);
        clamp_field!(local_link_integrity_errors);
        clamp_field!(out_of_sequence);
        clamp_field!(packet_seq_err);
        clamp_field!(roce_adp_retrans);
    }

    /// True if any counter strictly increased relative to `prev`.
    fn increased_relative_to(&self, prev: &Self) -> bool {
        let grew =
            |cur: Option<u64>, old: Option<u64>| matches!((cur, old), (Some(c), Some(o)) if c > o);
        grew(self.port_rcv_errors, prev.port_rcv_errors)
            || grew(self.port_xmit_discards, prev.port_xmit_discards)
            || grew(self.link_downed, prev.link_downed)
            || grew(self.symbol_error, prev.symbol_error)
            || grew(
                self.local_link_integrity_errors,
                prev.local_link_integrity_errors,
            )
            || grew(self.out_of_sequence, prev.out_of_sequence)
            || grew(self.packet_seq_err, prev.packet_seq_err)
            || grew(self.roce_adp_retrans, prev.roce_adp_retrans)
    }

    /// Compact `key=value` summary of every non-zero physical/link counter:
    /// `port_rcv_errors` -> `rcv_err`, `link_downed` -> `link_down`,
    /// `symbol_error` -> `sym_err`, `local_link_integrity_errors` -> `link_integ`.
    pub fn physical_summary(&self) -> Vec<String> {
        let pairs: [(&str, Option<u64>); 4] = [
            ("rcv_err", self.port_rcv_errors),
            ("link_down", self.link_downed),
            ("sym_err", self.symbol_error),
            ("link_integ", self.local_link_integrity_errors),
        ];
        pairs
            .into_iter()
            .filter_map(|(label, val)| val.filter(|&v| v > 0).map(|v| format!("{label}={v}")))
            .collect()
    }

    /// Compact `key=value` summary of every non-zero congestion/RoCE counter:
    /// `port_xmit_discards` -> `xmit_disc`, `out_of_sequence` -> `ooo`,
    /// `packet_seq_err` -> `pkt_seq`, `roce_adp_retrans` -> `roce_retx`.
    pub fn congestion_summary(&self) -> Vec<String> {
        let pairs: [(&str, Option<u64>); 4] = [
            ("xmit_disc", self.port_xmit_discards),
            ("ooo", self.out_of_sequence),
            ("pkt_seq", self.packet_seq_err),
            ("roce_retx", self.roce_adp_retrans),
        ];
        pairs
            .into_iter()
            .filter_map(|(label, val)| val.filter(|&v| v > 0).map(|v| format!("{label}={v}")))
            .collect()
    }

    /// Compact `key=value` summary across all 8 counters (physical first, then congestion/RoCE).
    #[cfg(test)]
    pub fn non_zero_summary(&self) -> Vec<String> {
        let mut out = self.physical_summary();
        out.extend(self.congestion_summary());
        out
    }
}

/// Canonical active-link rule shared by Uplink and Aurora: explicit `active` boolean wins when
/// present, falling back to `state.eq_ignore_ascii_case("ACTIVE")` when omitted.
pub fn is_rdma_link_active(active: Option<bool>, state: &str) -> bool {
    active.unwrap_or_else(|| state.eq_ignore_ascii_case("ACTIVE"))
}

#[derive(Default)]
struct PortErrorHistory {
    samples: VecDeque<(Instant, RdmaErrorCounters)>,
    last_error_at: Option<u64>,
}

/// Per-node rolling 5-minute delta tracker for cumulative ConnectX-7 RDMA error counters.
/// Keeps raw cumulative counts on `RdmaLink::errors` while populating `RdmaLink::errors_delta`
/// (increments observed over the trailing 5-minute window, starting at 0 on first baseline poll
/// so stale historical counts never trigger false alarms).
#[derive(Default)]
pub struct RdmaErrorTracker {
    ports: HashMap<String, PortErrorHistory>,
}

impl RdmaErrorTracker {
    pub fn apply(&mut self, links: &mut [RdmaLink], now: Instant, now_ms: u64) {
        for link in links {
            let Some(curr) = link.errors.as_ref() else {
                link.errors_delta = None;
                continue;
            };
            let hist = self.ports.entry(link.port.clone()).or_default();
            if let Some((last_at, prev)) = hist.samples.back().cloned() {
                if now.saturating_duration_since(last_at) >= RDMA_ERROR_WINDOW {
                    // Re-baseline after a telemetry gap >= window so stale outage counts are
                    // never misattributed to the trailing 5-minute window.
                    hist.samples.clear();
                } else {
                    // Apply counter resets per-counter so a simultaneous spike on another counter
                    // is never masked.
                    curr.clamp_regressed_history(&prev, &mut hist.samples);
                    if curr.increased_relative_to(&prev) {
                        hist.last_error_at = Some(now_ms);
                    }
                }
            }
            hist.samples.push_back((now, curr.clone()));
            while hist.samples.len() > 2
                && now.saturating_duration_since(hist.samples[1].0) >= RDMA_ERROR_WINDOW
            {
                hist.samples.pop_front();
            }
            while hist.samples.len() > MAX_RDMA_HISTORY_SAMPLES {
                hist.samples.pop_front();
            }
            let baseline = &hist.samples.front().expect("non-empty history").1;
            link.errors_delta = Some(curr.delta_since(baseline));
            link.last_error_at = hist.last_error_at;
        }
        // Evict stale/renamed port keys that have not been seen for > 2x the rolling window.
        let evict_after = RDMA_ERROR_WINDOW.saturating_mul(2);
        self.ports.retain(|_, h| {
            h.samples
                .back()
                .is_some_and(|(at, _)| now.saturating_duration_since(*at) < evict_after)
        });
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct RdmaLink {
    /// Device and port identifier, e.g. `"rocep1s0f0:1"`.
    pub port: String,
    /// Normalized link state (`"ACTIVE"`, `"DOWN"`, `"INIT"`, `"ARMED"`, etc.).
    pub state: String,
    pub active: bool,
    /// Raw link rate string reported by sysfs, e.g. `"200 Gb/sec (4X NDR)"`.
    pub rate: String,
    /// Parsed link speed in Gb/sec when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_gbps: Option<f64>,
    /// Cumulative lifetime ConnectX-7 / InfiniBand hardware counters exposed by sysfs.
    /// `Some(...)` means the driver exposes counters (even when all values are `0`); use
    /// `errors_delta` for active alerting so historical counters never latch permanent warnings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub errors: Option<RdmaErrorCounters>,
    /// Rolling 5-minute error counter increments observed by Uplink (starts at `0` on baseline
    /// capture and self-clears 5 minutes after the last error increment).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub errors_delta: Option<RdmaErrorCounters>,
    /// Epoch milliseconds when any RDMA error counter on this port last incremented.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_at: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct HostSample {
    pub cpu_pct: f32,
    pub mem_used_bytes: u64,
    pub mem_total_bytes: u64,
    pub cpu_temp_c: Option<f32>,
    pub host_power_w: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_rx_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_tx_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rdma_rx_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rdma_tx_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_read_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_write_bps: Option<f64>,
    /// ConnectX-7 / InfiniBand RDMA port link states and negotiated speeds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rdma_links: Vec<RdmaLink>,
}

pub struct HostReader {
    prev_ticks: Option<CpuTicks>,
    prev_io: Option<(Instant, IoCounters)>,
    rdma_tracker: RdmaErrorTracker,
}

impl HostReader {
    pub fn new() -> Self {
        let now = Instant::now();
        let mut rdma_tracker = RdmaErrorTracker::default();
        let mut init_links = read_rdma_links();
        rdma_tracker.apply(&mut init_links, now, now_millis());
        Self {
            prev_ticks: read_proc_stat(),
            prev_io: Some((now, read_io_counters())),
            rdma_tracker,
        }
    }

    pub fn sample(&mut self) -> HostSample {
        let now = Instant::now();
        let now_ticks = read_proc_stat();
        let mut cpu_pct = 0.0f32;
        if let (Some(prev), Some(curr)) = (self.prev_ticks, now_ticks) {
            let d_idle = curr.idle.saturating_sub(prev.idle);
            let d_total = curr.total.saturating_sub(prev.total);
            if d_total > 0 {
                cpu_pct =
                    (100.0 * (1.0 - (d_idle as f64 / d_total as f64))).clamp(0.0, 100.0) as f32;
            }
        }
        self.prev_ticks = now_ticks;

        let curr_io = read_io_counters();
        let dt_secs = self
            .prev_io
            .map(|(at, _)| now.saturating_duration_since(at).as_secs_f64());
        let rates = compute_io_rates(self.prev_io.map(|(_, c)| c), curr_io, dt_secs);
        self.prev_io = Some((now, curr_io));

        let (mem_used_bytes, mem_total_bytes) = read_meminfo();
        let (cpu_temp_c, host_power_w) = read_hwmon_sensors();
        let mut rdma_links = read_rdma_links();
        self.rdma_tracker.apply(&mut rdma_links, now, now_millis());

        HostSample {
            cpu_pct,
            mem_used_bytes,
            mem_total_bytes,
            cpu_temp_c,
            host_power_w,
            net_rx_bps: rates.net_rx_bps,
            net_tx_bps: rates.net_tx_bps,
            rdma_rx_bps: rates.rdma_rx_bps,
            rdma_tx_bps: rates.rdma_tx_bps,
            disk_read_bps: rates.disk_read_bps,
            disk_write_bps: rates.disk_write_bps,
            rdma_links,
        }
    }
}

pub fn compute_io_rates(
    prev: Option<IoCounters>,
    curr: IoCounters,
    dt_secs: Option<f64>,
) -> IoRates {
    let Some(prev) = prev else {
        return IoRates::default();
    };
    let Some(dt) = dt_secs.filter(|&d| d > 0.05) else {
        return IoRates::default();
    };
    let rdma = match (
        prev.rdma_rx_bytes,
        curr.rdma_rx_bytes,
        prev.rdma_tx_bytes,
        curr.rdma_tx_bytes,
    ) {
        (Some(prx), Some(crx), Some(ptx), Some(ctx)) => (
            Some(crx.saturating_sub(prx) as f64 / dt),
            Some(ctx.saturating_sub(ptx) as f64 / dt),
        ),
        _ => (None, None),
    };
    IoRates {
        net_rx_bps: Some(curr.net_rx_bytes.saturating_sub(prev.net_rx_bytes) as f64 / dt),
        net_tx_bps: Some(curr.net_tx_bytes.saturating_sub(prev.net_tx_bytes) as f64 / dt),
        rdma_rx_bps: rdma.0,
        rdma_tx_bps: rdma.1,
        disk_read_bps: Some(curr.disk_read_bytes.saturating_sub(prev.disk_read_bytes) as f64 / dt),
        disk_write_bps: Some(
            curr.disk_write_bytes.saturating_sub(prev.disk_write_bytes) as f64 / dt,
        ),
    }
}

pub fn is_physical_net_iface(name: &str) -> bool {
    let n = name.trim();
    if n.is_empty() || n == "lo" {
        return false;
    }
    ![
        "docker", "veth", "br-", "virbr", "cni", "flannel", "cali", "tun", "tap", "kube",
    ]
    .iter()
    .any(|pfx| n.starts_with(pfx))
}

/// Sum `(rx_bytes, tx_bytes)` across non-loopback/non-container interfaces in `/proc/net/dev`.
pub fn parse_proc_net_dev(text: &str) -> (u64, u64) {
    let mut rx_total = 0u64;
    let mut tx_total = 0u64;
    for line in text.lines() {
        let Some((iface, rest)) = line.split_once(':') else {
            continue;
        };
        if !is_physical_net_iface(iface) {
            continue;
        }
        let cols: Vec<u64> = rest
            .split_whitespace()
            .filter_map(|s| s.parse::<u64>().ok())
            .collect();
        if cols.len() >= 9 {
            rx_total = rx_total.saturating_add(cols[0]);
            tx_total = tx_total.saturating_add(cols[8]);
        }
    }
    (rx_total, tx_total)
}

/// Whether a `/proc/diskstats` device name is a whole physical block device (not a partition or loop).
pub fn is_physical_disk(name: &str) -> bool {
    let n = name.trim();
    if let Some(rest) = n.strip_prefix("nvme") {
        // Whole NVMe namespace: nvme0n1 (exclude partitions `nvme0n1p1` and multipath `nvme0c0n1`).
        if let Some((ctrl, ns)) = rest.split_once('n') {
            return !ctrl.is_empty()
                && !ns.is_empty()
                && ctrl.bytes().all(|b| b.is_ascii_digit())
                && ns.bytes().all(|b| b.is_ascii_digit());
        }
        return false;
    }
    if let Some(rest) = n.strip_prefix("mmcblk") {
        return !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit());
    }
    for pfx in ["sd", "vd", "xvd"] {
        if let Some(rest) = n.strip_prefix(pfx) {
            return !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_lowercase());
        }
    }
    false
}

/// Sum `(read_bytes, write_bytes)` across whole physical disks in `/proc/diskstats` (512 B/sector).
pub fn parse_proc_diskstats(text: &str) -> (u64, u64) {
    let mut read_sectors = 0u64;
    let mut write_sectors = 0u64;
    for line in text.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 10 {
            continue;
        }
        if !is_physical_disk(cols[2]) {
            continue;
        }
        if let Ok(r) = cols[5].parse::<u64>() {
            read_sectors = read_sectors.saturating_add(r);
        }
        if let Ok(w) = cols[9].parse::<u64>() {
            write_sectors = write_sectors.saturating_add(w);
        }
    }
    (
        read_sectors.saturating_mul(512),
        write_sectors.saturating_mul(512),
    )
}

/// Read total RDMA/RoCE `(rx_bytes, tx_bytes)` across `/sys/class/infiniband/*/ports/*/counters`.
/// Linux InfiniBand `port_{rcv,xmit}_data` counters are measured in 4-byte octets (dwords).
fn read_rdma_bytes() -> Option<(u64, u64)> {
    let root = Path::new("/sys/class/infiniband");
    let entries = fs::read_dir(root).ok()?;
    let mut rx = 0u64;
    let mut tx = 0u64;
    let mut found = false;
    for dev in entries.flatten() {
        let ports_dir = dev.path().join("ports");
        let Ok(ports) = fs::read_dir(ports_dir) else {
            continue;
        };
        for port in ports.flatten() {
            let counters = port.path().join("counters");
            let r =
                read_trimmed(&counters.join("port_rcv_data")).and_then(|s| s.parse::<u64>().ok());
            let t =
                read_trimmed(&counters.join("port_xmit_data")).and_then(|s| s.parse::<u64>().ok());
            if let (Some(r), Some(t)) = (r, t) {
                found = true;
                rx = rx.saturating_add(r.saturating_mul(4));
                tx = tx.saturating_add(t.saturating_mul(4));
            }
        }
    }
    found.then_some((rx, tx))
}

/// Normalize sysfs IB port `state` text such as `"4: ACTIVE"` -> `("ACTIVE", true)`.
pub fn parse_rdma_state(raw: &str) -> (String, bool) {
    let trimmed = raw.trim();
    let label = trimmed
        .split_once(':')
        .map(|(_, rhs)| rhs.trim())
        .unwrap_or(trimmed);
    let state = if label.is_empty() {
        "UNKNOWN".to_owned()
    } else {
        label.to_ascii_uppercase()
    };
    let active = state == "ACTIVE";
    (state, active)
}

/// Parse leading numeric speed from sysfs IB port `rate`, e.g. `"200 Gb/sec (4X NDR)"` -> `Some(200.0)`.
pub fn parse_rdma_rate_gbps(raw: &str) -> Option<f64> {
    let first = raw.split_whitespace().next()?;
    let val = first.parse::<f64>().ok()?;
    (val.is_finite() && val >= 0.0).then_some(val)
}

fn read_u64_counter(path: &Path) -> Option<u64> {
    read_trimmed(path).and_then(|s| s.parse::<u64>().ok())
}

fn read_rdma_port_errors(port_dir: &Path) -> Option<RdmaErrorCounters> {
    let counters = port_dir.join("counters");
    let hw = port_dir.join("hw_counters");
    let errs = RdmaErrorCounters {
        port_rcv_errors: read_u64_counter(&counters.join("port_rcv_errors")),
        port_xmit_discards: read_u64_counter(&counters.join("port_xmit_discards")),
        link_downed: read_u64_counter(&counters.join("link_downed")),
        symbol_error: read_u64_counter(&counters.join("symbol_error")),
        local_link_integrity_errors: read_u64_counter(
            &counters.join("local_link_integrity_errors"),
        ),
        out_of_sequence: read_u64_counter(&hw.join("out_of_sequence")),
        packet_seq_err: read_u64_counter(&hw.join("packet_seq_err")),
        roce_adp_retrans: read_u64_counter(&hw.join("roce_adp_retrans")),
    };
    (!errs.is_empty()).then_some(errs)
}

/// Parse comma-separated `key=value` RDMA error counters emitted by the remote SSH probe.
pub fn parse_rdma_error_counters(raw: &str) -> Option<RdmaErrorCounters> {
    let mut errs = RdmaErrorCounters::default();
    for part in raw.split(',') {
        let Some((k, v)) = part.split_once('=') else {
            continue;
        };
        let Ok(val) = v.trim().parse::<u64>() else {
            continue;
        };
        match k.trim() {
            "port_rcv_errors" => errs.port_rcv_errors = Some(val),
            "port_xmit_discards" => errs.port_xmit_discards = Some(val),
            "link_downed" => errs.link_downed = Some(val),
            "symbol_error" => errs.symbol_error = Some(val),
            "local_link_integrity_errors" => errs.local_link_integrity_errors = Some(val),
            "out_of_sequence" => errs.out_of_sequence = Some(val),
            "packet_seq_err" => errs.packet_seq_err = Some(val),
            "roce_adp_retrans" => errs.roce_adp_retrans = Some(val),
            _ => {}
        }
    }
    (!errs.is_empty()).then_some(errs)
}

/// Read RDMA/RoCE port link state, negotiated speed, and hardware error counters from
/// `/sys/class/infiniband/*/ports/*`.
pub fn read_rdma_links() -> Vec<RdmaLink> {
    read_rdma_links_from(Path::new("/sys/class/infiniband"))
}

/// Testable sysfs reader for RDMA/RoCE port state and hardware error counters.
pub fn read_rdma_links_from(root: &Path) -> Vec<RdmaLink> {
    let Ok(entries) = fs::read_dir(root) else {
        return Vec::new();
    };
    let mut links = Vec::new();
    for dev in entries.flatten() {
        let dev_name = dev.file_name().to_string_lossy().into_owned();
        let ports_dir = dev.path().join("ports");
        let Ok(ports) = fs::read_dir(ports_dir) else {
            continue;
        };
        for port in ports.flatten() {
            let port_num = port.file_name().to_string_lossy().into_owned();
            let raw_state = read_trimmed(&port.path().join("state")).unwrap_or_default();
            let raw_rate = read_trimmed(&port.path().join("rate")).unwrap_or_default();
            if raw_state.is_empty() && raw_rate.is_empty() {
                continue;
            }
            let (state, active) = parse_rdma_state(&raw_state);
            let rate_gbps = parse_rdma_rate_gbps(&raw_rate);
            let errors = read_rdma_port_errors(&port.path());
            links.push(RdmaLink {
                port: format!("{dev_name}:{port_num}"),
                state,
                active,
                rate: raw_rate,
                rate_gbps,
                errors,
                errors_delta: None,
                last_error_at: None,
            });
        }
    }
    links.sort_by(|a, b| a.port.cmp(&b.port));
    links
}

fn read_io_counters() -> IoCounters {
    let (net_rx_bytes, net_tx_bytes) = fs::read_to_string("/proc/net/dev")
        .map(|s| parse_proc_net_dev(&s))
        .unwrap_or((0, 0));
    let (disk_read_bytes, disk_write_bytes) = fs::read_to_string("/proc/diskstats")
        .map(|s| parse_proc_diskstats(&s))
        .unwrap_or((0, 0));
    let rdma = read_rdma_bytes();
    IoCounters {
        net_rx_bytes,
        net_tx_bytes,
        rdma_rx_bytes: rdma.map(|(r, _)| r),
        rdma_tx_bytes: rdma.map(|(_, t)| t),
        disk_read_bytes,
        disk_write_bytes,
    }
}

pub fn is_local_node_with_host(node: &str, local_short: &str) -> bool {
    let trimmed = node.trim().trim_end_matches('.');
    if trimmed.eq_ignore_ascii_case("localhost") || trimmed == "127.0.0.1" || trimmed == "::1" {
        return true;
    }
    let left = trimmed.split('.').next().unwrap_or(trimmed);
    !left.is_empty() && !local_short.is_empty() && left.eq_ignore_ascii_case(local_short)
}

pub fn is_local_node(node: &str) -> bool {
    is_local_node_with_host(node, &hostname_short())
}

/// Return true if two Spark node identifiers refer to the same cluster host (matching
/// case-insensitively or when both resolve to the local controller host/loopback alias).
pub fn same_spark_node(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b) || (is_local_node(a) && is_local_node(b))
}

pub fn hostname_short() -> String {
    if let Ok(s) = fs::read_to_string("/proc/sys/kernel/hostname") {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return trimmed.split('.').next().unwrap_or(trimmed).to_string();
        }
    }
    let mut buf = [0u8; 128];
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc == 0 {
        let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        let s = String::from_utf8_lossy(&buf[..len]);
        return s.split('.').next().unwrap_or("localhost").to_string();
    }
    "localhost".to_string()
}

pub(crate) fn parse_cpu_stat_line(line: &str) -> Option<CpuTicks> {
    if !line.starts_with("cpu ") {
        return None;
    }
    let nums: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|s| s.parse::<u64>().ok())
        .collect();
    if nums.len() < 4 {
        return None;
    }
    let idle = nums[3] + nums.get(4).copied().unwrap_or(0);
    let total = nums.iter().copied().sum();
    Some(CpuTicks { idle, total })
}

pub fn read_proc_stat() -> Option<CpuTicks> {
    let text = fs::read_to_string("/proc/stat").ok()?;
    parse_cpu_stat_line(text.lines().next()?)
}

pub(crate) fn parse_meminfo_text(text: &str) -> (u64, u64) {
    let mut total = 0u64;
    let mut avail: Option<u64> = None;
    let mut free = 0u64;
    let mut buffers = 0u64;
    let mut cached = 0u64;

    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else { continue };
        let Some(val) = parts.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        let bytes = val.saturating_mul(1024);
        match key {
            "MemTotal:" => total = bytes,
            "MemAvailable:" => avail = Some(bytes),
            "MemFree:" => free = bytes,
            "Buffers:" => buffers = bytes,
            "Cached:" => cached = bytes,
            _ => {}
        }
    }
    if total == 0 {
        return (0, 0);
    }
    let available = avail.unwrap_or_else(|| free.saturating_add(buffers).saturating_add(cached));
    (total.saturating_sub(available), total)
}

fn read_meminfo() -> (u64, u64) {
    let Ok(text) = fs::read_to_string("/proc/meminfo") else {
        return (0, 0);
    };
    parse_meminfo_text(&text)
}

fn read_trimmed(path: &Path) -> Option<String> {
    fs::read_to_string(path).ok().map(|s| s.trim().to_string())
}

/// Priority-aware `hwmon` thermal and host-power accumulator shared by local `/sys/class/hwmon`
/// and remote SSH probes so sibling CPU/SoC sensors consistently report the maximum temperature
/// within the highest available driver tier.
#[derive(Default)]
pub(crate) struct HwmonAccumulator {
    preferred_temp: Option<(u8, f32)>,
    acpi_max_temp: Option<f32>,
    grace_socket_w: Option<f32>,
    cpu_io_w: f32,
    saw_cpu_io: bool,
}

impl HwmonAccumulator {
    pub(crate) fn ingest(
        &mut self,
        driver: &str,
        temp_millic: Option<i64>,
        power_microw: Option<u64>,
        power_oem: &str,
    ) {
        let drv = driver.trim().to_ascii_lowercase();
        let prio = match drv.as_str() {
            "coretemp" | "k10temp" | "zenpower" => Some(3),
            "cpu_thermal" | "soc_thermal" => Some(2),
            _ => None,
        };
        if let Some(p) = prio {
            if let Some(mc) = temp_millic.filter(|&v| v > 0 && v < 150_000) {
                let c = mc as f32 / 1000.0;
                self.preferred_temp = match self.preferred_temp {
                    None => Some((p, c)),
                    Some((bp, _)) if p > bp => Some((p, c)),
                    Some((bp, prev)) if p == bp => Some((bp, prev.max(c))),
                    existing => existing,
                };
            }
        } else if drv.starts_with("acpitz") {
            if let Some(mc) = temp_millic.filter(|&v| v > 0 && v < 150_000) {
                let c = mc as f32 / 1000.0;
                self.acpi_max_temp = Some(self.acpi_max_temp.map_or(c, |m| m.max(c)));
            }
        } else if drv == "power_meter"
            && let Some(uw) = power_microw
        {
            let watts = uw as f32 / 1_000_000.0;
            let oem = power_oem.trim().to_ascii_lowercase();
            if oem.contains("grace")
                || (oem.contains("socket") && !oem.contains("cpu") && !oem.contains("sysio"))
            {
                self.grace_socket_w = Some(self.grace_socket_w.unwrap_or(0.0) + watts);
            } else if oem.contains("cpu") || oem.contains("sysio") {
                self.cpu_io_w += watts;
                self.saw_cpu_io = true;
            }
        }
    }

    pub(crate) fn finish(self) -> (Option<f32>, Option<f32>) {
        let cpu_temp = self.preferred_temp.map(|(_, c)| c).or(self.acpi_max_temp);
        let host_power = self.grace_socket_w.or(if self.saw_cpu_io {
            Some(self.cpu_io_w)
        } else {
            None
        });
        (cpu_temp, host_power)
    }
}

fn read_hwmon_sensors() -> (Option<f32>, Option<f32>) {
    let root = Path::new("/sys/class/hwmon");
    let Ok(entries) = fs::read_dir(root) else {
        return (None, None);
    };
    let mut acc = HwmonAccumulator::default();
    for entry in entries.flatten() {
        let dir = entry.path();
        let Some(drv) = read_trimmed(&dir.join("name")) else {
            continue;
        };
        let temp_mc = read_trimmed(&dir.join("temp1_input")).and_then(|s| s.parse::<i64>().ok());
        let power_uw =
            read_trimmed(&dir.join("power1_average")).and_then(|s| s.parse::<u64>().ok());
        let oem = read_trimmed(&dir.join("power1_oem_info")).unwrap_or_default();
        acc.ingest(&drv, temp_mc, power_uw, &oem);
    }
    acc.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_net_disk_and_computes_io_rates() {
        let net = "\
Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 9999999   100    0    0    0     0          0         0  9999999   100    0    0    0     0       0          0
docker0: 500000     1    0    0    0     0          0         0   500000     1    0    0    0     0       0          0
  enp1s0f0: 1000000  10  0    0    0     0          0         0  2000000    20    0    0    0     0       0          0
  roceP2p1: 5000000  50  0    0    0     0          0         0  6000000    60    0    0    0     0       0          0
";
        assert_eq!(parse_proc_net_dev(net), (6_000_000, 8_000_000));

        let disk = "\
 259       0 nvme0n1 100 0 4000 10 50 0 2000 5 0 0 0
 259       1 nvme0n1p1 100 0 4000 10 50 0 2000 5 0 0 0
   7       0 loop0 10 0 9999 0 0 0 0 0 0 0 0
   8       0 sda 10 0 1000 1 5 0 500 1 0 0 0
   8       1 sda1 10 0 1000 1 5 0 500 1 0 0 0
";
        assert_eq!(parse_proc_diskstats(disk), (5000 * 512, 2500 * 512));

        let prev = IoCounters {
            net_rx_bytes: 1_000_000,
            net_tx_bytes: 2_000_000,
            rdma_rx_bytes: Some(10_000_000),
            rdma_tx_bytes: Some(20_000_000),
            disk_read_bytes: 500_000,
            disk_write_bytes: 100_000,
        };
        let curr = IoCounters {
            net_rx_bytes: 3_000_000,
            net_tx_bytes: 6_000_000,
            rdma_rx_bytes: Some(50_000_000),
            rdma_tx_bytes: Some(80_000_000),
            disk_read_bytes: 2_500_000,
            disk_write_bytes: 600_000,
        };
        let rates = compute_io_rates(Some(prev), curr, Some(2.0));
        assert_eq!(rates.net_rx_bps, Some(1_000_000.0));
        assert_eq!(rates.net_tx_bps, Some(2_000_000.0));
        assert_eq!(rates.rdma_rx_bps, Some(20_000_000.0));
        assert_eq!(rates.rdma_tx_bps, Some(30_000_000.0));
        assert_eq!(rates.disk_read_bps, Some(1_000_000.0));
        assert_eq!(rates.disk_write_bps, Some(250_000.0));

        assert_eq!(parse_rdma_state("4: ACTIVE"), ("ACTIVE".into(), true));
        assert_eq!(parse_rdma_state("1: DOWN"), ("DOWN".into(), false));
        assert_eq!(parse_rdma_rate_gbps("200 Gb/sec (4X NDR)"), Some(200.0));
        assert_eq!(parse_rdma_rate_gbps("100 Gb/sec (4X EDR)"), Some(100.0));
    }

    #[test]
    fn reads_rdma_hardware_error_counters_from_sysfs_and_parses_kv_format() {
        let dir = std::env::temp_dir().join(format!("chaldea-sys-rdma-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let p1 = dir.join("rocep1s0f0/ports/1");
        let p2 = dir.join("rocep1s0f1/ports/1");
        fs::create_dir_all(p1.join("counters")).unwrap();
        fs::create_dir_all(p1.join("hw_counters")).unwrap();
        fs::create_dir_all(&p2).unwrap();

        fs::write(p1.join("state"), "4: ACTIVE\n").unwrap();
        fs::write(p1.join("rate"), "200 Gb/sec (4X NDR)\n").unwrap();
        fs::write(p1.join("counters/port_rcv_errors"), "3\n").unwrap();
        fs::write(p1.join("counters/port_xmit_discards"), "0\n").unwrap();
        fs::write(p1.join("counters/link_downed"), "1\n").unwrap();
        fs::write(p1.join("counters/symbol_error"), "not-a-number\n").unwrap();
        fs::write(p1.join("counters/local_link_integrity_errors"), "2\n").unwrap();
        fs::write(p1.join("hw_counters/out_of_sequence"), "5\n").unwrap();
        fs::write(p1.join("hw_counters/packet_seq_err"), "0\n").unwrap();
        fs::write(p1.join("hw_counters/roce_adp_retrans"), "11\n").unwrap();

        // Port without counters directories keeps `errors: None`.
        fs::write(p2.join("state"), "4: ACTIVE\n").unwrap();
        fs::write(p2.join("rate"), "200 Gb/sec (4X NDR)\n").unwrap();

        let links = read_rdma_links_from(&dir);
        assert_eq!(links.len(), 2);
        let e1 = links[0].errors.as_ref().expect("p1 counters present");
        assert_eq!(e1.port_rcv_errors, Some(3));
        assert_eq!(e1.port_xmit_discards, Some(0));
        assert_eq!(e1.link_downed, Some(1));
        assert_eq!(e1.symbol_error, None);
        assert_eq!(e1.local_link_integrity_errors, Some(2));
        assert_eq!(e1.out_of_sequence, Some(5));
        assert_eq!(e1.packet_seq_err, Some(0));
        assert_eq!(e1.roce_adp_retrans, Some(11));
        assert_eq!(e1.physical_errors(), 6);
        assert_eq!(e1.congestion_errors(), 16);
        assert_eq!(e1.total_errors(), 22);
        assert_eq!(
            e1.non_zero_summary(),
            vec![
                "rcv_err=3",
                "link_down=1",
                "link_integ=2",
                "ooo=5",
                "roce_retx=11",
            ]
        );
        assert!(links[1].errors.is_none());

        // Rolling 5-minute delta tracker starts at 0 on baseline (no stale historical alert),
        // surfaces new increments immediately, and self-clears after RDMA_ERROR_WINDOW elapses.
        let mut tracker = RdmaErrorTracker::default();
        let t0 = Instant::now();
        let mut tracked = links.clone();
        tracker.apply(&mut tracked, t0, 1_000);
        assert_eq!(
            tracked[0].errors_delta.as_ref().unwrap().total_errors(),
            0,
            "baseline poll must report 0 delta even with historical counts"
        );
        assert_eq!(tracked[0].last_error_at, None);

        // New physical + congestion errors appear in delta and update last_error_at.
        let mut step1 = links.clone();
        step1[0].errors.as_mut().unwrap().port_rcv_errors = Some(5); // +2
        step1[0].errors.as_mut().unwrap().port_xmit_discards = Some(10); // +10
        tracker.apply(&mut step1, t0 + Duration::from_secs(30), 31_000);
        let d1 = step1[0].errors_delta.as_ref().unwrap();
        assert_eq!(d1.physical_errors(), 2);
        assert_eq!(d1.congestion_errors(), 10);
        assert_eq!(step1[0].last_error_at, Some(31_000));

        // After 5 minutes with no further increments, active delta self-clears to 0.
        let mut step2 = step1.clone();
        tracker.apply(&mut step2, t0 + Duration::from_secs(335), 336_000);
        let d2 = step2[0].errors_delta.as_ref().unwrap();
        assert_eq!(d2.total_errors(), 0);
        assert_eq!(step2[0].last_error_at, Some(31_000));

        // L-2: Counter reset on one counter (port_rcv_errors) must NOT mask a simultaneous
        // genuine increment on another counter (link_downed).
        let mut step3 = step2.clone();
        step3[0].errors.as_mut().unwrap().port_rcv_errors = Some(0); // reset
        step3[0].errors.as_mut().unwrap().link_downed = Some(51); // +50 real flaps
        tracker.apply(&mut step3, t0 + Duration::from_secs(340), 341_000);
        let d3 = step3[0].errors_delta.as_ref().unwrap();
        assert_eq!(d3.port_rcv_errors, Some(0));
        assert_eq!(d3.link_downed, Some(50));
        assert_eq!(step3[0].last_error_at, Some(341_000));

        // L-1: Telemetry gap >= RDMA_ERROR_WINDOW re-baselines cleanly so outage-spanning errors
        // are not mislabelled as occurring in the last 5 minutes.
        let mut step4 = step3.clone();
        step4[0].errors.as_mut().unwrap().port_rcv_errors = Some(40);
        tracker.apply(&mut step4, t0 + Duration::from_secs(4000), 4_001_000);
        assert_eq!(
            step4[0].errors_delta.as_ref().unwrap().total_errors(),
            0,
            "telemetry gap >= 5m must re-baseline cleanly"
        );

        // Unified active-link precedence: explicit `active` wins over `state`.
        assert!(!is_rdma_link_active(Some(false), "ACTIVE"));
        assert!(is_rdma_link_active(Some(true), "DOWN"));
        assert!(is_rdma_link_active(None, "ACTIVE"));
        assert!(!is_rdma_link_active(None, "DOWN"));

        let parsed = parse_rdma_error_counters(
            "port_rcv_errors=4,roce_adp_retrans=9,unknown=7,symbol_error=bad,link_downed=0",
        )
        .unwrap();
        assert_eq!(parsed.port_rcv_errors, Some(4));
        assert_eq!(parsed.roce_adp_retrans, Some(9));
        assert_eq!(parsed.link_downed, Some(0));
        assert_eq!(parsed.symbol_error, None);
        assert_eq!(parsed.total_errors(), 13);
        assert!(parse_rdma_error_counters("").is_none());
        assert!(parse_rdma_error_counters("garbage=abc").is_none());

        let _ = fs::remove_dir_all(&dir);
    }
}
