//! Runtime-loaded NVML telemetry via `dlopen("libnvidia-ml.so.1")`.
//!
//! No compile-time CUDA or NVML headers are required; on hosts without NVIDIA
//! drivers, `NvmlReader::new()` degrades gracefully to zero GPUs.
//!
//! Derived from `corona` (https://github.com/original-el8/corona)
//! Copyright 2026 Jason Cook
//! Licensed under the Apache License, Version 2.0 (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: exposed extra NVML fields (`NvmlGpuExtra`) with serde support to
//! enrich Orbit GPU readings on the Uplink controller host.

use std::ffi::{CStr, CString, c_char, c_int, c_uint, c_ulonglong, c_void};
use std::fs;

use serde::{Deserialize, Serialize};

type FnInit = unsafe extern "C" fn() -> c_int;
type FnShutdown = unsafe extern "C" fn() -> c_int;
type FnGetCount = unsafe extern "C" fn(*mut c_uint) -> c_int;
type FnGetHandle = unsafe extern "C" fn(c_uint, *mut *mut c_void) -> c_int;
type FnGetName = unsafe extern "C" fn(*mut c_void, *mut c_char, c_uint) -> c_int;
type FnGetUint = unsafe extern "C" fn(*mut c_void, *mut c_uint) -> c_int;
type FnGetClock = unsafe extern "C" fn(*mut c_void, c_uint, *mut c_uint) -> c_int;
type FnGetPcie = unsafe extern "C" fn(*mut c_void, c_uint, *mut c_uint) -> c_int;
type FnGetThrottle = unsafe extern "C" fn(*mut c_void, *mut c_ulonglong) -> c_int;
type FnGetProcsV3 = unsafe extern "C" fn(*mut c_void, *mut c_uint, *mut NvmlProcessInfoV2) -> c_int;

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct NvmlProcessInfoV2 {
    pid: c_uint,
    used_gpu_memory: c_ulonglong,
    gpu_instance_id: c_uint,
    compute_instance_id: c_uint,
}

const THROTTLE_BITS: &[(u64, &str)] = &[
    (0x0000_0040, "SW-THERM"),
    (0x0000_0020, "HW-THERM"),
    (0x0000_0008, "HW-SLOW"),
    (0x0000_0004, "PWR-CAP"),
    (0x0000_0080, "PWR-BRK"),
    (0x0000_0010, "SYNC"),
];

const GPU_IDLE_BIT: u64 = 0x0000_0001;
const SW_POWER_CAP_BIT: u64 = 0x0000_0004;

pub fn decode_throttle_bits(bits: u64, pstate: Option<&str>) -> Vec<String> {
    let is_idle =
        (bits & GPU_IDLE_BIT) != 0 || pstate.is_some_and(|p| p.eq_ignore_ascii_case("P8"));
    let mut out = Vec::new();
    for &(mask, label) in THROTTLE_BITS {
        if (bits & mask) == 0 {
            continue;
        }
        // GB10/Blackwell asserts SwPowerCap (0x0004) alongside GpuIdle (0x0001) / P8 at ~4W idle.
        // Suppress that false-positive idle power cap while keeping real thermal/HW faults.
        if mask == SW_POWER_CAP_BIT && is_idle {
            continue;
        }
        out.push(label.to_owned());
    }
    out
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GpuProcess {
    pub pid: u32,
    pub name: String,
    pub used_bytes: u64,
}

/// Extra GPU readings NVML provides that `flare orbit metrics` does not carry.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct NvmlGpuExtra {
    pub index: u32,
    pub power_w: Option<f32>,
    pub power_limit_w: Option<f32>,
    pub sm_max_mhz: Option<u32>,
    pub mem_clk_mhz: Option<u32>,
    pub mem_max_mhz: Option<u32>,
    pub pstate: Option<String>,
    pub fan_pct: Option<u32>,
    pub pcie_tx_kbs: Option<u32>,
    pub pcie_rx_kbs: Option<u32>,
    pub throttle: Vec<String>,
    pub procs: Vec<GpuProcess>,
}

struct NvmlSyms {
    shutdown: FnShutdown,
    get_power: FnGetUint,
    get_power_limit: Option<FnGetUint>,
    get_clock: Option<FnGetClock>,
    get_max_clock: Option<FnGetClock>,
    get_pstate: Option<FnGetUint>,
    get_fan: Option<FnGetUint>,
    get_pcie: Option<FnGetPcie>,
    get_throttle: Option<FnGetThrottle>,
    get_procs_v3: Option<FnGetProcsV3>,
}

struct DeviceEntry {
    index: u32,
    handle: *mut c_void,
}

pub struct NvmlReader {
    lib_handle: *mut c_void,
    syms: Option<NvmlSyms>,
    devices: Vec<DeviceEntry>,
}

unsafe fn load_sym<T: Copy>(lib: *mut c_void, name: &str) -> Option<T> {
    let cname = CString::new(name).ok()?;
    let ptr = unsafe { libc::dlsym(lib, cname.as_ptr()) };
    if ptr.is_null() {
        return None;
    }
    Some(unsafe { std::mem::transmute_copy(&ptr) })
}

impl NvmlReader {
    pub fn new() -> Self {
        let mut lib_handle = std::ptr::null_mut();
        for lib_name in ["libnvidia-ml.so.1", "libnvidia-ml.so"] {
            if let Ok(cname) = CString::new(lib_name) {
                let h = unsafe { libc::dlopen(cname.as_ptr(), libc::RTLD_LAZY) };
                if !h.is_null() {
                    lib_handle = h;
                    break;
                }
            }
        }
        if lib_handle.is_null() {
            return Self {
                lib_handle,
                syms: None,
                devices: Vec::new(),
            };
        }

        let init_result = unsafe {
            let init: Option<FnInit> = load_sym(lib_handle, "nvmlInit_v2");
            let shutdown: Option<FnShutdown> = load_sym(lib_handle, "nvmlShutdown");
            let get_count: Option<FnGetCount> = load_sym(lib_handle, "nvmlDeviceGetCount_v2");
            let get_handle: Option<FnGetHandle> =
                load_sym(lib_handle, "nvmlDeviceGetHandleByIndex_v2");
            let _get_name: Option<FnGetName> = load_sym(lib_handle, "nvmlDeviceGetName");
            let get_power: Option<FnGetUint> = load_sym(lib_handle, "nvmlDeviceGetPowerUsage");

            match (init, shutdown, get_count, get_handle, get_power) {
                (
                    Some(init),
                    Some(shutdown),
                    Some(get_count),
                    Some(get_handle),
                    Some(get_power),
                ) => {
                    if init() != 0 {
                        None
                    } else {
                        let syms = NvmlSyms {
                            shutdown,
                            get_power,
                            get_power_limit: load_sym(
                                lib_handle,
                                "nvmlDeviceGetEnforcedPowerLimit",
                            ),
                            get_clock: load_sym(lib_handle, "nvmlDeviceGetClockInfo"),
                            get_max_clock: load_sym(lib_handle, "nvmlDeviceGetMaxClockInfo"),
                            get_pstate: load_sym(lib_handle, "nvmlDeviceGetPerformanceState"),
                            get_fan: load_sym(lib_handle, "nvmlDeviceGetFanSpeed"),
                            get_pcie: load_sym(lib_handle, "nvmlDeviceGetPcieThroughput"),
                            get_throttle: load_sym(
                                lib_handle,
                                "nvmlDeviceGetCurrentClocksThrottleReasons",
                            ),
                            get_procs_v3: load_sym(
                                lib_handle,
                                "nvmlDeviceGetComputeRunningProcesses_v3",
                            ),
                        };
                        let mut count: c_uint = 0;
                        let mut devices = Vec::new();
                        if get_count(&mut count) == 0 {
                            for i in 0..count.min(16) {
                                let mut h = std::ptr::null_mut();
                                if get_handle(i, &mut h) == 0 {
                                    // Confirm handle is readable; guarantee NUL termination.
                                    if let Some(f) = _get_name {
                                        let mut nbuf = [0 as c_char; 96];
                                        if f(h, nbuf.as_mut_ptr(), 95) == 0 {
                                            nbuf[95] = 0;
                                            let _ = CStr::from_ptr(nbuf.as_ptr());
                                        }
                                    }
                                    devices.push(DeviceEntry {
                                        index: i,
                                        handle: h,
                                    });
                                }
                            }
                        }
                        Some((syms, devices))
                    }
                }
                _ => None,
            }
        };

        match init_result {
            Some((syms, devices)) => Self {
                lib_handle,
                syms: Some(syms),
                devices,
            },
            None => {
                unsafe {
                    libc::dlclose(lib_handle);
                }
                Self {
                    lib_handle: std::ptr::null_mut(),
                    syms: None,
                    devices: Vec::new(),
                }
            }
        }
    }

    pub fn sample(&self) -> Vec<NvmlGpuExtra> {
        let Some(syms) = &self.syms else {
            return Vec::new();
        };

        let mut out = Vec::with_capacity(self.devices.len());
        for dev in &self.devices {
            let h = dev.handle;

            let mut pv: c_uint = 0;
            let power_w = if unsafe { (syms.get_power)(h, &mut pv) } == 0 {
                Some(pv as f32 / 1000.0)
            } else {
                None
            };

            let power_limit_w = syms.get_power_limit.and_then(|f| {
                let mut v: c_uint = 0;
                if unsafe { f(h, &mut v) } == 0 && v > 0 {
                    Some(v as f32 / 1000.0)
                } else {
                    None
                }
            });

            let sm_max_mhz = syms.get_max_clock.and_then(|f| {
                let mut v: c_uint = 0;
                // NVML_CLOCK_SM = 1 (0 is NVML_CLOCK_GRAPHICS).
                (unsafe { f(h, 1, &mut v) } == 0).then_some(v)
            });
            let mem_clk_mhz = syms.get_clock.and_then(|f| {
                let mut v: c_uint = 0;
                (unsafe { f(h, 2, &mut v) } == 0).then_some(v)
            });
            let mem_max_mhz = syms.get_max_clock.and_then(|f| {
                let mut v: c_uint = 0;
                (unsafe { f(h, 2, &mut v) } == 0).then_some(v)
            });

            let pstate = syms.get_pstate.and_then(|f| {
                let mut v: c_uint = 0;
                (unsafe { f(h, &mut v) } == 0 && v <= 15).then(|| format!("P{v}"))
            });

            let fan_pct = syms.get_fan.and_then(|f| {
                let mut v: c_uint = 0;
                (unsafe { f(h, &mut v) } == 0).then_some(v)
            });

            let pcie_tx_kbs = syms.get_pcie.and_then(|f| {
                let mut v: c_uint = 0;
                (unsafe { f(h, 0, &mut v) } == 0).then_some(v)
            });
            let pcie_rx_kbs = syms.get_pcie.and_then(|f| {
                let mut v: c_uint = 0;
                (unsafe { f(h, 1, &mut v) } == 0).then_some(v)
            });

            let mut throttle = Vec::new();
            if let Some(f) = syms.get_throttle {
                let mut bits: c_ulonglong = 0;
                if unsafe { f(h, &mut bits) } == 0 {
                    throttle = decode_throttle_bits(bits, pstate.as_deref());
                }
            }

            let mut procs = Vec::new();
            if let Some(f) = syms.get_procs_v3 {
                let mut count: c_uint = 16;
                let mut buf = vec![NvmlProcessInfoV2::default(); count as usize];
                let mut rc = unsafe { f(h, &mut count, buf.as_mut_ptr()) };
                // NVML_ERROR_INSUFFICIENT_SIZE = 7: grow buffer once to fit all active processes.
                if rc == 7 && count > 0 {
                    let cap = (count as usize).min(256);
                    count = cap as c_uint;
                    buf.resize(cap, NvmlProcessInfoV2::default());
                    rc = unsafe { f(h, &mut count, buf.as_mut_ptr()) };
                }
                if rc == 0 {
                    let n = (count as usize).min(buf.len());
                    for item in buf.iter().take(n) {
                        let used = if item.used_gpu_memory > (1u64 << 60) {
                            0
                        } else {
                            item.used_gpu_memory
                        };
                        procs.push(GpuProcess {
                            pid: item.pid,
                            name: proc_comm(item.pid),
                            used_bytes: used,
                        });
                    }
                    procs.sort_by_key(|a| std::cmp::Reverse(a.used_bytes));
                }
            }

            out.push(NvmlGpuExtra {
                index: dev.index,
                power_w,
                power_limit_w,
                sm_max_mhz,
                mem_clk_mhz,
                mem_max_mhz,
                pstate,
                fan_pct,
                pcie_tx_kbs,
                pcie_rx_kbs,
                throttle,
                procs,
            });
        }
        out
    }
}

impl Drop for NvmlReader {
    fn drop(&mut self) {
        if let Some(syms) = &self.syms {
            unsafe {
                let _ = (syms.shutdown)();
            }
        }
        // Intentionally do NOT call `dlclose` on `libnvidia-ml.so.1`: NVIDIA's NVML driver
        // can crash or leak event FDs across unload/reload cycles in the same process.
        let _ = self.lib_handle;
    }
}

fn is_generic_proc_wrapper(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return true;
    }
    if matches!(
        lower.as_str(),
        "python"
            | "python3"
            | "pt_main_thread"
            | "mainthread"
            | "bash"
            | "sh"
            | "zsh"
            | "env"
            | "uv"
            | "torchrun"
    ) {
        return true;
    }
    if let Some(rest) = lower.strip_prefix("python3.") {
        return rest.chars().all(|c| c.is_ascii_digit() || c == '.');
    }
    false
}

fn is_generic_script_name(stem: &str) -> bool {
    matches!(
        stem.to_ascii_lowercase().as_str(),
        "main" | "app" | "run" | "server" | "worker" | "cli" | "__main__" | "launch" | "start"
    )
}

fn extract_workload_from_argv(argv: &[&str]) -> Option<String> {
    if argv.is_empty() {
        return None;
    }
    // Skip argv[0] if it's a generic interpreter/wrapper (e.g. `/.../bin/python3`).
    let first_base = std::path::Path::new(argv[0])
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(argv[0]);
    if !is_generic_proc_wrapper(first_base) && !first_base.starts_with('-') {
        let stem = first_base.strip_suffix(".py").unwrap_or(first_base);
        if !stem.is_empty() {
            return Some(stem.to_owned());
        }
    }

    let mut i = 1usize;
    while i < argv.len() {
        let arg = argv[i].trim();
        if arg.is_empty() {
            i += 1;
            continue;
        }
        if arg == "-m" {
            if let Some(module) = argv.get(i + 1).map(|s| s.trim()).filter(|s| !s.is_empty()) {
                let top = module.split('.').next().unwrap_or(module);
                if !matches!(
                    top.to_ascii_lowercase().as_str(),
                    "torch" | "multiprocessing" | "runpy" | "accelerate"
                ) && !is_generic_proc_wrapper(top)
                {
                    return Some(top.to_owned());
                }
                i += 2;
                continue;
            }
            break;
        }
        if arg == "-c" {
            // Inline snippet (e.g. `from multiprocessing.spawn ...` or `import ignition...`):
            // check for recognizable module names, otherwise stop scanning.
            if let Some(code) = argv.get(i + 1) {
                for known in ["ignition", "vllm", "sglang", "comfy", "flare"] {
                    if code.to_ascii_lowercase().contains(known) {
                        return Some(known.to_owned());
                    }
                }
            }
            return None;
        }
        if arg.starts_with('-') {
            // Skip interpreter flags (e.g. `-u`, `-O`, `-W`, `-X`).
            if matches!(arg, "-W" | "-X") {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        let path = std::path::Path::new(arg);
        let base = path.file_name().and_then(|s| s.to_str()).unwrap_or(arg);
        let stem = base.strip_suffix(".py").unwrap_or(base);
        if is_generic_script_name(stem)
            && let Some(parent) = path
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|s| s.to_str())
            && !parent.is_empty()
            && !matches!(parent, "bin" | "src" | "scripts" | "app" | "local" | "usr")
        {
            return Some(parent.to_owned());
        }
        if !stem.is_empty() && !is_generic_proc_wrapper(stem) {
            return Some(stem.to_owned());
        }
        i += 1;
    }
    None
}

/// Resolve a human-friendly GPU workload name from `/proc/<pid>/comm`, `/proc/<pid>/cmdline`
/// argv tokens, and a fallback executable name (such as `nvidia-smi`'s `process_name`).
/// Avoids displaying generic `python` / `pt_main_thread` when the actual script or module
/// (e.g. `ignition`, `ComfyUI`, `vllm`, `flare`) is identifiable.
pub fn resolve_proc_name(fallback: &str, comm: Option<&str>, argv: &[&str]) -> String {
    if let Some(c) = comm.map(str::trim).filter(|s| !s.is_empty())
        && !is_generic_proc_wrapper(c)
    {
        return c.to_owned();
    }
    if let Some(workload) = extract_workload_from_argv(argv) {
        return workload;
    }
    if let Some(c) = comm.map(str::trim).filter(|s| !s.is_empty()) {
        return c.to_owned();
    }
    std::path::Path::new(fallback.trim())
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback.trim())
        .to_owned()
}

fn proc_comm(pid: u32) -> String {
    let comm = fs::read_to_string(format!("/proc/{pid}/comm"))
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let cmdline_raw = fs::read(format!("/proc/{pid}/cmdline")).ok();
    let argv_owned: Vec<String> = cmdline_raw
        .map(|bytes| {
            bytes
                .split(|&b| b == 0)
                .filter(|s| !s.is_empty())
                .map(|s| String::from_utf8_lossy(s).into_owned())
                .collect()
        })
        .unwrap_or_default();
    let argv_refs: Vec<&str> = argv_owned.iter().map(String::as_str).collect();
    let fallback = format!("pid:{pid}");
    resolve_proc_name(&fallback, comm.as_deref(), &argv_refs)
}

/// Condense verbose NVIDIA product strings into a 4-6 character callsign.
pub fn short_gpu_name(raw: &str, index: u32) -> String {
    let upper = raw.trim().to_ascii_uppercase();
    let tokens: Vec<&str> = upper.split_whitespace().collect();

    for &tok in &tokens {
        let is_dc = matches!(tok, "L40S" | "L40" | "L4" | "T4" | "V100")
            || (tok.starts_with("GB")
                && tok.len() >= 4
                && tok[2..].chars().all(|c| c.is_ascii_digit()))
            || ((tok.starts_with('B') || tok.starts_with('H') || tok.starts_with('A'))
                && tok.len() == 4
                && tok[1..].chars().all(|c| c.is_ascii_digit()));
        if is_dc {
            return tok.to_string();
        }
    }

    for w in tokens.windows(3) {
        if w[0] == "RTX"
            && w[1] == "PRO"
            && w[2].len() == 4
            && w[2].ends_with("000")
            && let Some(d) = w[2].chars().next().filter(|c| c.is_ascii_digit())
        {
            return format!("PRO{d}K");
        }
    }

    for i in 0..tokens.len() {
        if (tokens[i] == "RTX" || tokens[i] == "GTX") && i + 1 < tokens.len() {
            let next = tokens[i + 1];
            if next.starts_with('A')
                && next.len() == 5
                && next.ends_with("000")
                && let Some(d) = next.chars().nth(1).filter(|c| c.is_ascii_digit())
            {
                return format!("A{d}K");
            }
            if next.len() == 4 && next.ends_with("000") && next.chars().all(|c| c.is_ascii_digit())
            {
                return format!("RTX{}K", &next[..1]);
            }
            if next.len() == 4 && next.chars().all(|c| c.is_ascii_digit()) {
                let suffix = match tokens.get(i + 2).copied() {
                    Some("TI") => "Ti",
                    Some("SUPER") => "S",
                    _ => "",
                };
                return format!("{next}{suffix}");
            }
        }
    }

    let ignore = [
        "NVIDIA",
        "GEFORCE",
        "TESLA",
        "QUADRO",
        "WORKSTATION",
        "EDITION",
        "BLACKWELL",
        "MAX-Q",
        "LAPTOP",
        "GPU",
    ];
    for &tok in &tokens {
        if !ignore.contains(&tok) {
            return tok.chars().take(6).collect();
        }
    }
    format!("GPU{index}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gpu_callsigns_cover_workstation_datacenter_and_consumer() {
        assert_eq!(
            short_gpu_name("NVIDIA RTX PRO 6000 Blackwell Max-Q Workstation Edition", 0),
            "PRO6K"
        );
        assert_eq!(short_gpu_name("NVIDIA GB300", 1), "GB300");
        assert_eq!(short_gpu_name("NVIDIA GB10", 0), "GB10");
        assert_eq!(short_gpu_name("NVIDIA H100 80GB HBM3", 0), "H100");
        assert_eq!(short_gpu_name("NVIDIA GeForce RTX 4090", 0), "4090");
        assert_eq!(short_gpu_name("NVIDIA GeForce RTX 3090 Ti", 0), "3090Ti");
    }

    #[test]
    fn resolves_friendly_gpu_process_names_from_comm_and_cmdline() {
        assert_eq!(
            resolve_proc_name("/usr/bin/python", Some("ignition"), &["/usr/bin/python"]),
            "ignition"
        );
        assert_eq!(
            resolve_proc_name(
                "/opt/venv/bin/python",
                Some("python3.13"),
                &[
                    "/opt/venv/bin/python",
                    "-u",
                    "-m",
                    "ignition.worker",
                    "--rank",
                    "2"
                ]
            ),
            "ignition"
        );
        assert_eq!(
            resolve_proc_name(
                "/opt/venv/bin/python",
                Some("pt_main_thread"),
                &[
                    "/opt/venv/bin/python",
                    "/srv/ComfyUI/main.py",
                    "--port",
                    "7676"
                ]
            ),
            "ComfyUI"
        );
        assert_eq!(
            resolve_proc_name(
                "/opt/venv/bin/python",
                Some("python"),
                &[
                    "/opt/venv/bin/python",
                    "-m",
                    "vllm.entrypoints.openai.api_server"
                ]
            ),
            "vllm"
        );
        assert_eq!(
            resolve_proc_name("/usr/local/bin/flare", None, &[]),
            "flare"
        );
        // Idle P8 / GpuIdle (0x0001) suppresses false-positive GB10 SwPowerCap (0x0004),
        // while real active P0 power caps and hardware thermal faults still surface.
        assert!(decode_throttle_bits(0x0005, Some("P8")).is_empty());
        assert!(decode_throttle_bits(0x0004, Some("P8")).is_empty());
        assert_eq!(decode_throttle_bits(0x0004, Some("P0")), vec!["PWR-CAP"]);
        assert_eq!(decode_throttle_bits(0x0025, Some("P8")), vec!["HW-THERM"]);
    }
}
