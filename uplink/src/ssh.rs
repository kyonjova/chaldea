//! Peer-node host and GPU telemetry over multiplexed OpenSSH (`ControlMaster`).
//!
//! Automatically discovers all peer nodes from the live Orbit metrics stream (skipping the local
//! controller host, which uses direct `/proc` + `dlopen` NVML). For each peer node, SSH targets
//! are resolved in priority order:
//! 1. Explicit `[ssh.nodes]` entry in `uplink.toml` (e.g. `spark-1 = "spark-1-fabric"`).
//! 2. The Orbit node name itself (matches DNS or `~/.ssh/config`).
//! 3. The host/IP from `~/.config/flare/orbit.toml` `[[node]].address` (read-only; keys are
//!    never opened).
//!
//! Multiplexed `ControlMaster` design and single-roundtrip `nvidia-smi` probe derived from
//! `astrolabe` (https://github.com/original-el8/astrolabe),
//! Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES, Apache-2.0
//! (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: async Tokio execution, `/proc/stat` CPU delta + `/sys/class/hwmon`
//! Grace power sampling, `orbit.toml` node-address fallback, and `[ssh.nodes]` alias mapping.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Deserialize;
use tokio::process::Command;

use crate::config::SshConfig;
use crate::metrics::Store;
use crate::nvml::{GpuProcess, NvmlGpuExtra};
use crate::sys::{
    CpuTicks, HostSample, IoCounters, RdmaErrorTracker, RdmaLink, compute_io_rates, hostname_short,
    is_physical_disk, is_physical_net_iface, parse_rdma_error_counters, parse_rdma_rate_gbps,
    parse_rdma_state,
};

const PROBE_TIMEOUT: Duration = Duration::from_secs(4);
const FAILURE_COOLDOWN: Duration = Duration::from_secs(60);

const REMOTE_PROBE_CMD: &str = "\
echo '---STAT---'; \
head -n 1 /proc/stat 2>/dev/null; \
echo '---MEM---'; \
awk '/^(MemTotal|MemAvailable|MemFree|Buffers|Cached):/{print $1,$2}' /proc/meminfo 2>/dev/null; \
echo '---HWMON---'; \
for d in /sys/class/hwmon/hwmon*; do \
  [ -r \"$d/name\" ] || continue; \
  n=$(cat \"$d/name\" 2>/dev/null); \
  t=$(cat \"$d/temp1_input\" 2>/dev/null || true); \
  p=$(cat \"$d/power1_average\" 2>/dev/null || true); \
  o=$(cat \"$d/power1_oem_info\" 2>/dev/null || true); \
  printf '%s|%s|%s|%s\\n' \"$n\" \"$t\" \"$p\" \"$o\"; \
done; \
echo '---GPU---'; \
nvidia-smi --query-gpu=index,uuid,power.draw,power.limit,clocks.max.sm,clocks.current.memory,clocks.max.memory,pstate,fan.speed,clocks_event_reasons.active --format=csv,noheader,nounits 2>/dev/null \
|| nvidia-smi --query-gpu=index,uuid,power.draw,power.limit,clocks.max.sm,clocks.current.memory,clocks.max.memory,pstate,fan.speed,clocks_throttle_reasons.active --format=csv,noheader,nounits 2>/dev/null || true; \
echo '---PROC---'; \
P=$(nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader,nounits 2>/dev/null || true); \
[ -n \"$P\" ] && printf '%s\\n' \"$P\"; \
echo '---PROCMETA---'; \
for pid in $(printf '%s\\n' \"$P\" | awk -F',' '{gsub(/ /,\"\",$2); if($2~/^[0-9]+$/) print $2}' | sort -u); do \
  c=$(cat \"/proc/$pid/comm\" 2>/dev/null || true); \
  a=$(tr '\\0' '\\037' < \"/proc/$pid/cmdline\" 2>/dev/null | head -c 512 || true); \
  printf '%s|%s|%s\\n' \"$pid\" \"$c\" \"$a\"; \
done; \
echo '---NET---'; \
cat /proc/net/dev 2>/dev/null || true; \
echo '---RDMA---'; \
for p in /sys/class/infiniband/*/ports/*/counters; do \
  [ -r \"$p/port_rcv_data\" ] || continue; \
  r=$(cat \"$p/port_rcv_data\" 2>/dev/null || true); \
  t=$(cat \"$p/port_xmit_data\" 2>/dev/null || true); \
  printf '%s %s\\n' \"$r\" \"$t\"; \
done; \
echo '---RDMA-LINKS---'; \
for d in /sys/class/infiniband/*/ports/*; do \
  [ -r \"$d/state\" ] || continue; \
  dev=$(basename \"$(dirname \"$(dirname \"$d\")\")\"); \
  pnum=$(basename \"$d\"); \
  st=$(tr '\\r\\n' '  ' < \"$d/state\" 2>/dev/null || true); \
  rt=$(tr '\\r\\n' '  ' < \"$d/rate\" 2>/dev/null || true); \
  ec=\"\"; \
  for c in port_rcv_errors port_xmit_discards link_downed symbol_error local_link_integrity_errors; do \
    [ -r \"$d/counters/$c\" ] && v=$(tr -d '[:space:]' < \"$d/counters/$c\" 2>/dev/null || true) && [ -n \"$v\" ] && ec=\"${ec:+$ec,}$c=$v\"; \
  done; \
  for c in out_of_sequence packet_seq_err roce_adp_retrans; do \
    [ -r \"$d/hw_counters/$c\" ] && v=$(tr -d '[:space:]' < \"$d/hw_counters/$c\" 2>/dev/null || true) && [ -n \"$v\" ] && ec=\"${ec:+$ec,}$c=$v\"; \
  done; \
  printf '%s:%s|%s|%s|%s\\n' \"$dev\" \"$pnum\" \"$st\" \"$rt\" \"$ec\"; \
done; \
echo '---DISK---'; \
cat /proc/diskstats 2>/dev/null || true";

#[derive(Default, Deserialize)]
struct OrbitNodesFile {
    #[serde(default)]
    node: Vec<OrbitNodeEntry>,
}

#[derive(Deserialize)]
struct OrbitNodeEntry {
    name: String,
    #[serde(default)]
    address: String,
}

fn default_orbit_config() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config/flare/orbit.toml"))
}

/// Extract host/IP from an Orbit `address` string (`198.51.100.11:29801`, `[::1]:29801`, `host`).
pub fn extract_host(address: &str) -> Option<String> {
    let trimmed = address
        .trim()
        .strip_prefix("http://")
        .or_else(|| address.trim().strip_prefix("https://"))
        .unwrap_or(address.trim());
    let authority = trimmed.split('/').next()?.trim();
    if authority.is_empty() {
        return None;
    }
    let host = if let Some(rest) = authority.strip_prefix('[') {
        rest.split(']').next()?
    } else if let Some((h, _)) = authority.rsplit_once(':') {
        h
    } else {
        authority
    };
    (!host.is_empty()).then(|| host.to_owned())
}

/// Read `name -> host/IP` from `orbit.toml`. Returns an empty map if the file is absent or
/// unreadable; keys and fingerprints are ignored.
pub fn load_orbit_addresses(path: Option<&Path>) -> HashMap<String, String> {
    let owned = match path {
        Some(p) => Some(p.to_path_buf()),
        None => default_orbit_config(),
    };
    let Some(path) = owned else {
        return HashMap::new();
    };
    let Ok(text) = fs::read_to_string(path) else {
        return HashMap::new();
    };
    let Ok(parsed) = toml::from_str::<OrbitNodesFile>(&text) else {
        return HashMap::new();
    };
    parsed
        .node
        .into_iter()
        .filter_map(|n| extract_host(&n.address).map(|host| (n.name, host)))
        .collect()
}

fn apply_user(target: &str, user: Option<&str>) -> String {
    let trimmed = target.trim();
    if trimmed.is_empty() || trimmed.contains('@') {
        return trimmed.to_owned();
    }
    match user.map(str::trim).filter(|u| !u.is_empty()) {
        Some(u) => format!("{u}@{trimmed}"),
        None => trimmed.to_owned(),
    }
}

/// Build ordered unique SSH target candidates for `node_name`.
pub fn candidate_targets(
    node_name: &str,
    config: &SshConfig,
    orbit_addrs: &HashMap<String, String>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut push = |raw: &str| {
        let formatted = apply_user(raw, config.user.as_deref());
        if !formatted.is_empty() && !out.contains(&formatted) {
            out.push(formatted);
        }
    };
    if let Some(explicit) = config.nodes.get(node_name) {
        push(explicit);
    }
    push(node_name);
    if let Some(addr) = orbit_addrs.get(node_name) {
        push(addr);
    }
    out
}

fn parse_opt_f32(s: &str) -> Option<f32> {
    let t = s.trim();
    if t.is_empty() || t.eq_ignore_ascii_case("[N/A]") || t.eq_ignore_ascii_case("N/A") {
        return None;
    }
    t.parse::<f32>().ok().filter(|v| v.is_finite())
}

fn parse_opt_u32(s: &str) -> Option<u32> {
    parse_opt_f32(s)
        .filter(|&v| v >= 0.0)
        .map(|v| v.round() as u32)
}

fn decode_throttle(raw: &str, pstate: Option<&str>) -> Vec<String> {
    let t = raw.trim();
    let hex = t
        .strip_prefix("0x")
        .or_else(|| t.strip_prefix("0X"))
        .unwrap_or(t);
    let Ok(bits) = u64::from_str_radix(hex, 16) else {
        return Vec::new();
    };
    crate::nvml::decode_throttle_bits(bits, pstate)
}

/// Parse the output of `REMOTE_PROBE_CMD` into CPU ticks, I/O counters, host summary, and per-GPU extras.
pub fn parse_remote_probe(
    stdout: &str,
    prev_ticks: Option<CpuTicks>,
    prev_io: Option<IoCounters>,
    dt_secs: Option<f64>,
) -> (Option<CpuTicks>, IoCounters, HostSample, Vec<NvmlGpuExtra>) {
    let mut section = "";
    let mut now_ticks = None;
    let mut mem_total = 0u64;
    let mut mem_avail = None;
    let mut mem_free = 0u64;
    let mut buffers = 0u64;
    let mut cached = 0u64;
    let mut preferred_temp: Option<(u8, f32)> = None;
    let mut acpi_temp: Option<f32> = None;
    let mut grace_w: Option<f32> = None;
    let mut cpu_io_w = 0.0f32;
    let mut saw_cpu_io = false;
    let mut gpus: Vec<(String, NvmlGpuExtra)> = Vec::new();
    let mut proc_meta: std::collections::BTreeMap<u32, (String, Vec<String>)> =
        std::collections::BTreeMap::new();
    let mut net_rx_bytes = 0u64;
    let mut net_tx_bytes = 0u64;
    let mut rdma_rx_bytes = 0u64;
    let mut rdma_tx_bytes = 0u64;
    let mut saw_rdma = false;
    let mut rdma_links: Vec<RdmaLink> = Vec::new();
    let mut disk_read_sectors = 0u64;
    let mut disk_write_sectors = 0u64;

    for raw_line in stdout.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with("---") && line.ends_with("---") {
            section = line;
            continue;
        }
        match section {
            "---STAT---" => {
                if line.starts_with("cpu ") {
                    let nums: Vec<u64> = line
                        .split_whitespace()
                        .skip(1)
                        .filter_map(|s| s.parse::<u64>().ok())
                        .collect();
                    if nums.len() >= 4 {
                        let idle = nums[3] + nums.get(4).copied().unwrap_or(0);
                        let total = nums.iter().copied().sum();
                        now_ticks = Some(CpuTicks { idle, total });
                    }
                }
            }
            "---MEM---" => {
                let mut parts = line.split_whitespace();
                if let (Some(k), Some(v)) = (
                    parts.next(),
                    parts.next().and_then(|s| s.parse::<u64>().ok()),
                ) {
                    let bytes = v.saturating_mul(1024);
                    match k {
                        "MemTotal:" => mem_total = bytes,
                        "MemAvailable:" => mem_avail = Some(bytes),
                        "MemFree:" => mem_free = bytes,
                        "Buffers:" => buffers = bytes,
                        "Cached:" => cached = bytes,
                        _ => {}
                    }
                }
            }
            "---HWMON---" => {
                let parts: Vec<&str> = line.split('|').collect();
                if parts.len() < 4 {
                    continue;
                }
                let drv = parts[0].trim().to_ascii_lowercase();
                let prio = match drv.as_str() {
                    "coretemp" | "k10temp" | "zenpower" => Some(3),
                    "cpu_thermal" | "soc_thermal" => Some(2),
                    _ => None,
                };
                if let Some(p) = prio {
                    if let Ok(mc) = parts[1].trim().parse::<i64>()
                        && mc > 0
                        && mc < 150_000
                    {
                        let c = mc as f32 / 1000.0;
                        if preferred_temp.is_none_or(|(bp, _)| p > bp) {
                            preferred_temp = Some((p, c));
                        }
                    }
                } else if drv.starts_with("acpitz") {
                    if let Ok(mc) = parts[1].trim().parse::<i64>()
                        && mc > 0
                        && mc < 150_000
                    {
                        let c = mc as f32 / 1000.0;
                        acpi_temp = Some(acpi_temp.map_or(c, |m| m.max(c)));
                    }
                } else if drv == "power_meter"
                    && let Ok(uw) = parts[2].trim().parse::<u64>()
                {
                    let watts = uw as f32 / 1_000_000.0;
                    let oem = parts[3].trim().to_ascii_lowercase();
                    if oem.contains("grace")
                        || (oem.contains("socket")
                            && !oem.contains("cpu")
                            && !oem.contains("sysio"))
                    {
                        grace_w = Some(grace_w.unwrap_or(0.0) + watts);
                    } else if oem.contains("cpu") || oem.contains("sysio") {
                        cpu_io_w += watts;
                        saw_cpu_io = true;
                    }
                }
            }
            "---GPU---" => {
                let cols: Vec<&str> = line.split(',').collect();
                if cols.len() < 10 {
                    continue;
                }
                let Some(index) = cols[0].trim().parse::<u32>().ok() else {
                    continue;
                };
                let uuid = cols[1].trim().to_owned();
                let pstate = {
                    let s = cols[7].trim();
                    (s.starts_with('P') && s.len() <= 3).then(|| s.to_owned())
                };
                let throttle = decode_throttle(cols[9], pstate.as_deref());
                gpus.push((
                    uuid,
                    NvmlGpuExtra {
                        index,
                        power_w: parse_opt_f32(cols[2]),
                        power_limit_w: parse_opt_f32(cols[3]).filter(|&w| w > 0.0),
                        sm_max_mhz: parse_opt_u32(cols[4]),
                        mem_clk_mhz: parse_opt_u32(cols[5]),
                        mem_max_mhz: parse_opt_u32(cols[6]),
                        pstate,
                        fan_pct: parse_opt_u32(cols[8]),
                        pcie_tx_kbs: None,
                        pcie_rx_kbs: None,
                        throttle,
                        procs: Vec::new(),
                    },
                ));
            }
            "---PROC---" => {
                let cols: Vec<&str> = line.split(',').collect();
                if cols.len() < 4 {
                    continue;
                }
                let uuid = cols[0].trim();
                let Some(pid) = cols[1].trim().parse::<u32>().ok() else {
                    continue;
                };
                let full_name = cols[2..cols.len() - 1].join(",");
                let full_name = full_name.trim();
                let name = Path::new(full_name)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or(full_name)
                    .to_owned();
                let used_bytes = cols
                    .last()
                    .and_then(|s| {
                        let t = s.trim();
                        (!t.is_empty() && !t.starts_with('[') && t != "N/A")
                            .then(|| t.parse::<f64>().ok())
                            .flatten()
                    })
                    .filter(|v| v.is_finite() && *v >= 0.0)
                    .map(|mib| (mib * 1024.0 * 1024.0) as u64)
                    .unwrap_or(0);
                if let Some((_, extra)) = gpus.iter_mut().find(|(u, _)| u == uuid) {
                    extra.procs.push(GpuProcess {
                        pid,
                        name,
                        used_bytes,
                    });
                }
            }
            "---PROCMETA---" => {
                let mut parts = line.splitn(3, '|');
                let Some(pid) = parts.next().and_then(|s| s.trim().parse::<u32>().ok()) else {
                    continue;
                };
                let comm = parts.next().unwrap_or("").trim().to_owned();
                let cmdline = parts.next().unwrap_or("");
                let argv: Vec<String> = cmdline
                    .split('\x1f')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect();
                proc_meta.insert(pid, (comm, argv));
            }
            "---NET---" => {
                if let Some((iface, rest)) = line.split_once(':')
                    && is_physical_net_iface(iface)
                {
                    let cols: Vec<u64> = rest
                        .split_whitespace()
                        .filter_map(|s| s.parse::<u64>().ok())
                        .collect();
                    if cols.len() >= 9 {
                        net_rx_bytes = net_rx_bytes.saturating_add(cols[0]);
                        net_tx_bytes = net_tx_bytes.saturating_add(cols[8]);
                    }
                }
            }
            "---RDMA---" => {
                let mut parts = line.split_whitespace();
                if let (Some(r), Some(t)) = (
                    parts.next().and_then(|s| s.parse::<u64>().ok()),
                    parts.next().and_then(|s| s.parse::<u64>().ok()),
                ) {
                    saw_rdma = true;
                    rdma_rx_bytes = rdma_rx_bytes.saturating_add(r.saturating_mul(4));
                    rdma_tx_bytes = rdma_tx_bytes.saturating_add(t.saturating_mul(4));
                }
            }
            "---RDMA-LINKS---" => {
                let cols: Vec<&str> = line.splitn(4, '|').collect();
                if cols.len() >= 2 {
                    let port = cols[0].trim();
                    let raw_state = cols[1].trim();
                    let raw_rate = cols.get(2).copied().unwrap_or("").trim();
                    let raw_errs = cols.get(3).copied().unwrap_or("").trim();
                    if !port.is_empty() {
                        let (state, active) = parse_rdma_state(raw_state);
                        let rate_gbps = parse_rdma_rate_gbps(raw_rate);
                        let errors = parse_rdma_error_counters(raw_errs);
                        rdma_links.push(RdmaLink {
                            port: port.to_owned(),
                            state,
                            active,
                            rate: raw_rate.to_owned(),
                            rate_gbps,
                            errors,
                            errors_delta: None,
                            last_error_at: None,
                        });
                    }
                }
            }
            "---DISK---" => {
                let cols: Vec<&str> = line.split_whitespace().collect();
                if cols.len() >= 10 && is_physical_disk(cols[2]) {
                    if let Ok(r) = cols[5].parse::<u64>() {
                        disk_read_sectors = disk_read_sectors.saturating_add(r);
                    }
                    if let Ok(w) = cols[9].parse::<u64>() {
                        disk_write_sectors = disk_write_sectors.saturating_add(w);
                    }
                }
            }
            _ => {}
        }
    }

    for (_, extra) in &mut gpus {
        for proc in &mut extra.procs {
            if let Some((comm, argv)) = proc_meta.get(&proc.pid) {
                let argv_refs: Vec<&str> = argv.iter().map(String::as_str).collect();
                proc.name = crate::nvml::resolve_proc_name(
                    &proc.name,
                    (!comm.is_empty()).then_some(comm.as_str()),
                    &argv_refs,
                );
            }
        }
        extra.procs.sort_by_key(|p| std::cmp::Reverse(p.used_bytes));
    }

    let mut cpu_pct = 0.0f32;
    if let (Some(prev), Some(curr)) = (prev_ticks, now_ticks) {
        let d_idle = curr.idle.saturating_sub(prev.idle);
        let d_total = curr.total.saturating_sub(prev.total);
        if d_total > 0 {
            cpu_pct = (100.0 * (1.0 - (d_idle as f64 / d_total as f64))).clamp(0.0, 100.0) as f32;
        }
    }

    let mem_used_bytes = if mem_total > 0 {
        let avail =
            mem_avail.unwrap_or_else(|| mem_free.saturating_add(buffers).saturating_add(cached));
        mem_total.saturating_sub(avail)
    } else {
        0
    };
    let curr_io = IoCounters {
        net_rx_bytes,
        net_tx_bytes,
        rdma_rx_bytes: saw_rdma.then_some(rdma_rx_bytes),
        rdma_tx_bytes: saw_rdma.then_some(rdma_tx_bytes),
        disk_read_bytes: disk_read_sectors.saturating_mul(512),
        disk_write_bytes: disk_write_sectors.saturating_mul(512),
    };
    let rates = compute_io_rates(prev_io, curr_io, dt_secs);
    rdma_links.sort_by(|a, b| a.port.cmp(&b.port));
    let host = HostSample {
        cpu_pct,
        mem_used_bytes,
        mem_total_bytes: mem_total,
        cpu_temp_c: preferred_temp.map(|(_, c)| c).or(acpi_temp),
        host_power_w: grace_w.or(if saw_cpu_io { Some(cpu_io_w) } else { None }),
        net_rx_bps: rates.net_rx_bps,
        net_tx_bps: rates.net_tx_bps,
        rdma_rx_bps: rates.rdma_rx_bps,
        rdma_tx_bps: rates.rdma_tx_bps,
        disk_read_bps: rates.disk_read_bps,
        disk_write_bps: rates.disk_write_bps,
        rdma_links,
    };

    (
        now_ticks,
        curr_io,
        host,
        gpus.into_iter().map(|(_, g)| g).collect(),
    )
}

fn control_path() -> String {
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            let uid = unsafe { libc::geteuid() };
            std::env::temp_dir().join(format!("chaldea-ssh-{uid}"))
        });
    let dir = base.join("chaldea-ssh");
    let _ = std::fs::create_dir_all(&dir);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
    }
    dir.join("cm-%C").display().to_string()
}

async fn close_control_master(target: &str, cp: &str) {
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        Command::new("ssh")
            .args([
                "-n",
                "-O",
                "exit",
                "-o",
                &format!("ControlPath={cp}"),
                "-o",
                "LogLevel=ERROR",
                "--",
                target,
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .status(),
    )
    .await;
}

async fn ensure_control_master(target: &str, cp: &str) -> bool {
    if target.starts_with('-') {
        return false;
    }
    let check = Command::new("ssh")
        .args([
            "-n",
            "-O",
            "check",
            "-o",
            &format!("ControlPath={cp}"),
            "-o",
            "LogLevel=ERROR",
            "--",
            target,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status();
    if let Ok(Ok(st)) = tokio::time::timeout(Duration::from_secs(2), check).await
        && st.success()
    {
        return true;
    }

    // Spawn persistent background master with ServerAlive timeouts so half-open TCP drops recover quickly.
    let start = Command::new("ssh")
        .args([
            "-n",
            "-f",
            "-N",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=2",
            "-o",
            "ServerAliveInterval=5",
            "-o",
            "ServerAliveCountMax=2",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-o",
            "ControlMaster=yes",
            "-o",
            "ControlPersist=60",
            "-o",
            &format!("ControlPath={cp}"),
            "-o",
            "LogLevel=ERROR",
            "--",
            target,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status();
    matches!(
        tokio::time::timeout(PROBE_TIMEOUT, start).await,
        Ok(Ok(st)) if st.success()
    )
}

async fn run_probe(target: &str) -> Option<String> {
    if target.starts_with('-') {
        return None;
    }
    let cp = control_path();
    if !ensure_control_master(target, &cp).await {
        return None;
    }
    let res = tokio::time::timeout(
        PROBE_TIMEOUT,
        Command::new("ssh")
            .args([
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=2",
                "-o",
                &format!("ControlPath={cp}"),
                "-o",
                "LogLevel=ERROR",
                "--",
                target,
                REMOTE_PROBE_CMD,
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await;
    match res {
        Ok(Ok(output)) if output.status.success() => {
            Some(String::from_utf8_lossy(&output.stdout).into_owned())
        }
        Err(_) => {
            // Timed out: tear down wedged ControlMaster so the next cycle can reconnect cleanly.
            close_control_master(target, &cp).await;
            None
        }
        _ => None,
    }
}

fn is_local(node_name: &str, local_short: &str) -> bool {
    let left = node_name.split('.').next().unwrap_or(node_name);
    !left.is_empty() && left.eq_ignore_ascii_case(local_short)
}

#[derive(Default)]
struct PeerState {
    pinned_target: Option<String>,
    prev_ticks: Option<CpuTicks>,
    prev_io: Option<(Instant, IoCounters)>,
    rdma_tracker: RdmaErrorTracker,
    failed_at: Option<Instant>,
}

/// Background task polling all non-local Orbit cluster nodes over multiplexed SSH.
pub async fn supervise(config: SshConfig, store: Arc<Store>) {
    let local_short = hostname_short();
    let interval = Duration::from_secs(config.interval_seconds.max(1));
    let mut orbit_addrs = load_orbit_addresses(config.orbit_config.as_deref());
    let mut last_orbit_reload = Instant::now();
    let mut peers: HashMap<String, PeerState> = HashMap::new();

    loop {
        if last_orbit_reload.elapsed() >= Duration::from_secs(60) {
            orbit_addrs = load_orbit_addresses(config.orbit_config.as_deref());
            last_orbit_reload = Instant::now();
        }

        let nodes = store.node_names();
        for node_name in nodes {
            if is_local(&node_name, &local_short) {
                continue;
            }
            let peer = peers.entry(node_name.clone()).or_default();
            if peer
                .failed_at
                .is_some_and(|at| at.elapsed() < FAILURE_COOLDOWN)
            {
                continue;
            }

            let stdout = if let Some(target) = peer.pinned_target.as_deref() {
                match run_probe(target).await {
                    Some(out) => Some(out),
                    None => {
                        peer.pinned_target = None;
                        None
                    }
                }
            } else {
                let mut found = None;
                for cand in candidate_targets(&node_name, &config, &orbit_addrs) {
                    if let Some(out) = run_probe(&cand).await {
                        peer.pinned_target = Some(cand);
                        found = Some(out);
                        break;
                    }
                }
                found
            };

            if let Some(stdout) = stdout {
                peer.failed_at = None;
                let now = Instant::now();
                let dt_secs = peer
                    .prev_io
                    .map(|(at, _)| now.saturating_duration_since(at).as_secs_f64());
                let (ticks, io, mut host, gpus) = parse_remote_probe(
                    &stdout,
                    peer.prev_ticks,
                    peer.prev_io.map(|(_, c)| c),
                    dt_secs,
                );
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as u64);
                peer.rdma_tracker.apply(&mut host.rdma_links, now, now_ms);
                peer.prev_ticks = ticks;
                peer.prev_io = Some((now, io));
                store.set_node_telemetry(node_name, host, gpus);
            } else {
                peer.failed_at = Some(Instant::now());
            }
        }

        tokio::time::sleep(interval).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_ssh_candidates_with_alias_and_orbit_fallback() {
        let mut cfg = SshConfig {
            enabled: true,
            user: Some("operator".into()),
            ..SshConfig::default()
        };
        cfg.nodes.insert("spark-1".into(), "spark-1-fabric".into());
        let orbit = HashMap::from([
            ("spark-1".into(), "198.51.100.11".into()),
            ("spark-2".into(), "198.51.100.12".into()),
        ]);

        // Explicit alias comes first, then node name, then orbit.toml IP.
        assert_eq!(
            candidate_targets("spark-1", &cfg, &orbit),
            vec![
                "operator@spark-1-fabric",
                "operator@spark-1",
                "operator@198.51.100.11"
            ]
        );
        // Unmapped future node (`spark-2`) automatically falls back to its orbit.toml IP.
        assert_eq!(
            candidate_targets("spark-2", &cfg, &orbit),
            vec!["operator@spark-2", "operator@198.51.100.12"]
        );
        assert_eq!(
            extract_host("198.51.100.12:29801").as_deref(),
            Some("198.51.100.12")
        );
        assert_eq!(extract_host("[::1]:29801").as_deref(), Some("::1"));

        let dir = std::env::temp_dir().join(format!("chaldea-orbit-toml-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("orbit.toml");
        fs::write(
            &path,
            "[[node]]\nname = \"spark-0\"\naddress = \"198.51.100.10:29801\"\n\
             [[node]]\nname = \"spark-1\"\naddress = \"198.51.100.11:29801\"\n\
             [[node]]\nname = \"spark-2\"\naddress = \"198.51.100.12:29801\"\n",
        )
        .unwrap();
        let loaded = load_orbit_addresses(Some(&path));
        assert_eq!(
            loaded.get("spark-1").map(String::as_str),
            Some("198.51.100.11")
        );
        assert_eq!(
            loaded.get("spark-2").map(String::as_str),
            Some("198.51.100.12")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parses_remote_probe_output_for_host_and_gpus() {
        let sample = "\
---STAT---
cpu  200 0 100 700 0 0 0 0
---MEM---
MemTotal: 134217728
MemAvailable: 16777216
---HWMON---
cpu_thermal|52000||
power_meter||38500000|Grace Socket Power
---GPU---
0, GPU-7d63b1d9, 89.4, 140.0, 2415, 4266, 4266, P0, [N/A], 0x0000000000000004
---PROC---
GPU-7d63b1d9, 4201, /home/operator/.local/bin/flare, 102400
GPU-7d63b1d9, 4202, /home/operator/.venv/bin/python, 86400
---PROCMETA---
4202|pt_main_thread|/home/operator/.venv/bin/python\x1f-u\x1f-m\x1fignition.worker\x1f--rank\x1f1
---NET---
  enp1s0f0: 5000000 10 0 0 0 0 0 0 9000000 10 0 0 0 0 0 0
---RDMA---
25000000 50000000
---RDMA-LINKS---
rocep1s0f0:1|4: ACTIVE|200 Gb/sec (4X NDR)|port_rcv_errors=2,link_downed=1,roce_adp_retrans=7
rocep1s0f1:1|1: DOWN|0 Gb/sec
---DISK---
 259 0 nvme0n1 100 0 6000 10 50 0 2000 5 0 0 0
";
        let prev = CpuTicks {
            idle: 600,
            total: 800,
        };
        let prev_io = IoCounters {
            net_rx_bytes: 1_000_000,
            net_tx_bytes: 1_000_000,
            rdma_rx_bytes: Some(20_000_000),
            rdma_tx_bytes: Some(40_000_000),
            disk_read_bytes: 2000 * 512,
            disk_write_bytes: 1000 * 512,
        };
        let (ticks, io, host, gpus) =
            parse_remote_probe(sample, Some(prev), Some(prev_io), Some(2.0));
        assert_eq!(ticks.unwrap().total, 1000);
        assert_eq!(io.rdma_rx_bytes, Some(100_000_000));
        assert!((host.cpu_pct - 50.0).abs() < 0.01);
        assert_eq!(host.mem_total_bytes, 128 << 30);
        assert_eq!(host.mem_used_bytes, 112 << 30);
        assert_eq!(host.cpu_temp_c, Some(52.0));
        assert_eq!(host.host_power_w, Some(38.5));
        assert_eq!(host.net_rx_bps, Some(2_000_000.0));
        assert_eq!(host.net_tx_bps, Some(4_000_000.0));
        assert_eq!(host.rdma_rx_bps, Some(40_000_000.0));
        assert_eq!(host.rdma_tx_bps, Some(80_000_000.0));
        assert_eq!(host.disk_read_bps, Some(1_024_000.0));
        assert_eq!(host.disk_write_bps, Some(256_000.0));
        assert_eq!(host.rdma_links.len(), 2);
        assert_eq!(host.rdma_links[0].port, "rocep1s0f0:1");
        assert!(host.rdma_links[0].active);
        assert_eq!(host.rdma_links[0].state, "ACTIVE");
        assert_eq!(host.rdma_links[0].rate_gbps, Some(200.0));
        let e0 = host.rdma_links[0]
            .errors
            .as_ref()
            .expect("4th column RDMA error counters parsed");
        assert_eq!(e0.port_rcv_errors, Some(2));
        assert_eq!(e0.link_downed, Some(1));
        assert_eq!(e0.roce_adp_retrans, Some(7));
        assert_eq!(e0.total_errors(), 10);
        assert_eq!(host.rdma_links[1].port, "rocep1s0f1:1");
        assert!(!host.rdma_links[1].active);
        assert_eq!(host.rdma_links[1].state, "DOWN");
        assert!(host.rdma_links[1].errors.is_none());
        assert_eq!(gpus.len(), 1);
        assert_eq!(gpus[0].index, 0);
        assert_eq!(gpus[0].power_w, Some(89.4));
        assert_eq!(gpus[0].power_limit_w, Some(140.0));
        assert_eq!(gpus[0].sm_max_mhz, Some(2415));
        assert_eq!(gpus[0].pstate.as_deref(), Some("P0"));
        assert_eq!(gpus[0].throttle, vec!["PWR-CAP"]);
        assert_eq!(gpus[0].procs.len(), 2);
        assert_eq!(gpus[0].procs[0].name, "flare");
        assert_eq!(gpus[0].procs[0].used_bytes, 102400 * 1024 * 1024);
        assert_eq!(gpus[0].procs[1].name, "ignition");
        assert_eq!(gpus[0].procs[1].used_bytes, 86400 * 1024 * 1024);

        // Verify the remote SSH probe command itself has valid POSIX/bash syntax.
        let st = std::process::Command::new("bash")
            .args(["-n", "-c", REMOTE_PROBE_CMD])
            .status()
            .unwrap();
        assert!(st.success(), "REMOTE_PROBE_CMD failed bash -n syntax check");
    }
}
