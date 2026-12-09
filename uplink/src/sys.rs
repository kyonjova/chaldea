//! Host telemetry collected directly from Linux `/proc` and `/sys/class/hwmon`.
//!
//! Derived from `corona` (https://github.com/original-el8/corona)
//! Copyright 2026 Jason Cook
//! Licensed under the Apache License, Version 2.0 (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: added serde serialization for Uplink API responses.

use std::fs;
use std::path::Path;
use std::time::Instant;

use serde::{Deserialize, Serialize};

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
}

impl HostReader {
    pub fn new() -> Self {
        Self {
            prev_ticks: read_proc_stat(),
            prev_io: Some((Instant::now(), read_io_counters())),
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
        let rdma_links = read_rdma_links();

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

/// Read RDMA/RoCE port link state and negotiated speed from `/sys/class/infiniband/*/ports/*`.
pub fn read_rdma_links() -> Vec<RdmaLink> {
    let root = Path::new("/sys/class/infiniband");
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
            links.push(RdmaLink {
                port: format!("{dev_name}:{port_num}"),
                state,
                active,
                rate: raw_rate,
                rate_gbps,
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

pub fn read_proc_stat() -> Option<CpuTicks> {
    let text = fs::read_to_string("/proc/stat").ok()?;
    let line = text.lines().next()?;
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

fn read_meminfo() -> (u64, u64) {
    let Ok(text) = fs::read_to_string("/proc/meminfo") else {
        return (0, 0);
    };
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

fn read_trimmed(path: &Path) -> Option<String> {
    fs::read_to_string(path).ok().map(|s| s.trim().to_string())
}

fn read_hwmon_sensors() -> (Option<f32>, Option<f32>) {
    let root = Path::new("/sys/class/hwmon");
    let Ok(entries) = fs::read_dir(root) else {
        return (None, None);
    };

    let mut preferred_temp: Option<(u8, f32)> = None;
    let mut acpi_max_temp: Option<f32> = None;
    let mut grace_socket_w: Option<f32> = None;
    let mut cpu_io_w = 0.0f32;
    let mut saw_cpu_io = false;

    for entry in entries.flatten() {
        let dir = entry.path();
        let Some(drv) = read_trimmed(&dir.join("name")).map(|s| s.to_ascii_lowercase()) else {
            continue;
        };

        let prio = match drv.as_str() {
            "coretemp" | "k10temp" | "zenpower" => Some(3),
            "cpu_thermal" | "soc_thermal" => Some(2),
            _ => None,
        };

        if let Some(p) = prio {
            if let Some(mc) = read_trimmed(&dir.join("temp1_input"))
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|&v| v > 0 && v < 150_000)
            {
                let c = mc as f32 / 1000.0;
                preferred_temp = match preferred_temp {
                    None => Some((p, c)),
                    Some((bp, _)) if p > bp => Some((p, c)),
                    Some((bp, prev)) if p == bp => Some((bp, prev.max(c))),
                    existing => existing,
                };
            }
        } else if drv.starts_with("acpitz") {
            if let Some(mc) = read_trimmed(&dir.join("temp1_input"))
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|&v| v > 0 && v < 150_000)
            {
                let c = mc as f32 / 1000.0;
                acpi_max_temp = Some(acpi_max_temp.map_or(c, |m| m.max(c)));
            }
        } else if drv == "power_meter"
            && let Some(uw) =
                read_trimmed(&dir.join("power1_average")).and_then(|s| s.parse::<u64>().ok())
        {
            let watts = uw as f32 / 1_000_000.0;
            let oem = read_trimmed(&dir.join("power1_oem_info"))
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_default();
            if oem.contains("grace")
                || (oem.contains("socket") && !oem.contains("cpu") && !oem.contains("sysio"))
            {
                grace_socket_w = Some(grace_socket_w.unwrap_or(0.0) + watts);
            } else if oem.contains("cpu") || oem.contains("sysio") {
                cpu_io_w += watts;
                saw_cpu_io = true;
            }
        }
    }

    let cpu_temp = preferred_temp.map(|(_, c)| c).or(acpi_max_temp);
    let host_power = grace_socket_w.or(if saw_cpu_io { Some(cpu_io_w) } else { None });
    (cpu_temp, host_power)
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
}
