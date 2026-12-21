//! Read-only Network UPS Tools (`upsd`) monitor & two-stage battery protection.
//!
//! Connects over plain TCP to a NUT server (e.g. a Raspberry Pi running `nut-server` at
//! `192.0.2.50:3493`) using only anonymous read-only `LIST VAR` queries — no NUT write
//! credentials are stored in `uplink.toml`.
//!
//! Safety invariants:
//! - `ERR DATA-STALE` and transient TCP disconnects NEVER trigger an unload or shutdown
//!   (CyberPower USB HID controllers momentarily re-enumerate after relay cycles).
//! - Unloading on battery (`OL -> OB` sustained past `debounce_seconds`) stops runtime Flare
//!   groups and controllable auxiliary services ONLY — never deleting model weights, FLARE
//!   cores, or saved group definitions on disk.
//! - Auto-shutdown (`shutdown_after_seconds` or `LB` / `low_battery_pct`) dispatches
//!   `maint::request_shutdown` (peers first, controller last) with `ntfy` alerting.
//! - On utility restoration (`OB -> OL`), cancels any pending shutdown countdown and either
//!   stays idle (`on_restore = "stay_idle"`, default) or resumes the unloaded saved group(s)
//!   after `restore_settle_seconds` of continuous `OL` (`on_restore = "resume_last"`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::api::App;
use crate::maint;
use crate::notify;
use crate::quiet_hours;

const NUT_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const NUT_IO_TIMEOUT: Duration = Duration::from_secs(4);
const SHUTDOWN_RETRY_COOLDOWN: Duration = Duration::from_secs(15);
const MAX_NUT_LINES: usize = 512;
const MAX_NUT_LINE_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpsRestoreMode {
    /// Cancel shutdown countdown and stay unloaded until manually started (default).
    #[default]
    StayIdle,
    /// After `restore_settle_seconds` of stable mains power (`OL`), resume saved group(s)
    /// that were unloaded when the outage began (skipping any occupied nodes).
    ResumeLast,
}

impl UpsRestoreMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StayIdle => "stay_idle",
            Self::ResumeLast => "resume_last",
        }
    }
}

/// Optional read-only NUT UPS protection configuration (`[ups]` in `uplink.toml`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UpsConfig {
    /// Enable background NUT polling and automatic on-battery protection.
    pub enabled: bool,
    /// Hostname or IP of the NUT `upsd` server (e.g. `"192.0.2.50"`).
    pub host: String,
    /// TCP port of the NUT `upsd` server [default: 3493].
    pub port: u16,
    /// UPS device name defined in `ups.conf` (e.g. `"cyberpower"`).
    pub ups_name: String,
    /// Seconds between NUT `LIST VAR` polls [default: 5, clamped 2..=60].
    pub poll_interval_seconds: u64,
    /// Continuous seconds on battery (`OB`) required before unloading models (ignores brief flickers) [default: 10].
    pub debounce_seconds: u64,
    /// Unload all running Flare groups & controllable auxiliary services once `OB` exceeds debounce [default: true].
    pub unload_on_battery: bool,
    /// Continuous seconds on battery before shutting down the Spark fleet (`0` disables auto-shutdown) [default: 300].
    pub shutdown_after_seconds: u64,
    /// Trigger immediate fleet shutdown if battery charge drops to or below this percent (`0` disables) [default: 20].
    pub low_battery_pct: u8,
    /// Action when utility power (`OL`) returns before shutdown (`"stay_idle"` or `"resume_last"`).
    pub on_restore: UpsRestoreMode,
    /// Seconds of stable `OL` power required before `resume_last` restarts unloaded groups [default: 60].
    pub restore_settle_seconds: u64,
}

impl Default for UpsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host: "127.0.0.1".to_owned(),
            port: 3493,
            ups_name: "cyberpower".to_owned(),
            poll_interval_seconds: 5,
            debounce_seconds: 10,
            unload_on_battery: true,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            on_restore: UpsRestoreMode::StayIdle,
            restore_settle_seconds: 60,
        }
    }
}

impl UpsConfig {
    pub fn is_valid_ups_name(name: &str) -> bool {
        !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    }

    pub fn poll_interval(&self) -> Duration {
        Duration::from_secs(self.poll_interval_seconds.clamp(2, 60))
    }

    pub fn debounce(&self) -> Duration {
        Duration::from_secs(self.debounce_seconds.min(300))
    }

    pub fn restore_settle(&self) -> Duration {
        Duration::from_secs(self.restore_settle_seconds.clamp(5, 1800))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpsReading {
    pub raw_status: String,
    pub status_label: String,
    pub on_line: bool,
    pub on_battery: bool,
    pub low_battery: bool,
    pub charging: bool,
    pub discharging: bool,
    pub forced_shutdown: bool,
    pub battery_charge: Option<u8>,
    pub battery_runtime_secs: Option<u64>,
    pub load_pct: Option<u8>,
    pub realpower_nominal_w: Option<u32>,
    pub estimated_load_w: Option<u32>,
    pub input_voltage: Option<f64>,
    pub output_voltage: Option<f64>,
    pub model: Option<String>,
}

impl UpsReading {
    pub fn from_vars(vars: &BTreeMap<String, String>) -> Self {
        let raw_status = vars.get("ups.status").cloned().unwrap_or_default();
        let tokens: Vec<&str> = raw_status.split_whitespace().collect();
        let has = |tok: &str| tokens.contains(&tok);
        let on_line = has("OL");
        let on_battery = has("OB");
        let low_battery = has("LB");
        let charging = has("CHRG");
        let discharging = has("DISCHRG");
        let forced_shutdown = has("FSD");

        let status_label = if forced_shutdown {
            format!("Forced Shutdown ({raw_status})")
        } else if on_battery && low_battery {
            format!("Low Battery ({raw_status})")
        } else if on_battery {
            format!("On Battery ({raw_status})")
        } else if on_line && charging {
            format!("On Mains · Charging ({raw_status})")
        } else if on_line {
            format!("On Mains ({raw_status})")
        } else if raw_status.trim().is_empty() {
            "Unknown".to_owned()
        } else {
            raw_status.clone()
        };

        // Reject non-finite or out-of-range NUT telemetry rather than saturating to 0% or 100%,
        // so corrupted readings like "-5", "NaN", or "-inf" can never trigger false low-battery
        // shutdowns.
        let battery_charge = vars
            .get("battery.charge")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|n| n.is_finite() && (0.0..=100.0).contains(n))
            .map(|n| n.round() as u8);
        let battery_runtime_secs = vars
            .get("battery.runtime")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|n| n.is_finite() && *n >= 0.0 && *n <= u64::MAX as f64)
            .map(|n| n.round() as u64);
        let load_pct = vars
            .get("ups.load")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|n| n.is_finite() && (0.0..=f64::from(u8::MAX)).contains(n))
            .map(|n| n.round() as u8);
        let realpower_nominal_w = vars
            .get("ups.realpower.nominal")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|n| n.is_finite() && *n > 0.0 && *n <= f64::from(u32::MAX))
            .map(|n| n.round() as u32);
        let estimated_load_w = match (load_pct, realpower_nominal_w) {
            (Some(pct), Some(nom)) => Some(((u64::from(pct) * u64::from(nom)) / 100) as u32),
            _ => None,
        };
        let input_voltage = vars
            .get("input.voltage")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|n| n.is_finite() && *n >= 0.0);
        let output_voltage = vars
            .get("output.voltage")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|n| n.is_finite() && *n >= 0.0);
        let model = vars
            .get("ups.model")
            .or_else(|| vars.get("device.model"))
            .cloned();

        Self {
            raw_status,
            status_label,
            on_line,
            on_battery,
            low_battery,
            charging,
            discharging,
            forced_shutdown,
            battery_charge,
            battery_runtime_secs,
            load_pct,
            realpower_nominal_w,
            estimated_load_w,
            input_voltage,
            output_voltage,
            model,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum NutPollOutcome {
    Ok(UpsReading),
    /// NUT responded with `ERR DATA-STALE` (e.g. momentary CyberPower USB HID re-enumeration).
    Stale,
    /// Network timeout, connection refused, or protocol error.
    Unreachable(String),
}

fn unescape_nut_quoted(s: &str) -> String {
    let trimmed = s.trim();
    let inner = trimmed
        .strip_prefix('"')
        .and_then(|x| x.strip_suffix('"'))
        .unwrap_or(trimmed);
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == '\\'
            && let Some(next) = chars.next()
        {
            out.push(next);
            continue;
        }
        out.push(c);
    }
    out
}

/// Parse a `VAR <ups> <key> "<val>"` line from NUT `LIST VAR`.
fn parse_nut_var_line(line: &str) -> Option<(String, String)> {
    let rest = line.strip_prefix("VAR ")?;
    let (_ups, rest) = rest.split_once(' ')?;
    let (key, val) = rest.split_once(' ')?;
    if key.is_empty() {
        return None;
    }
    Some((key.to_owned(), unescape_nut_quoted(val)))
}

/// Poll `LIST VAR <ups_name>` from a NUT `upsd` server over plain TCP.
pub async fn poll_nut_vars(host: &str, port: u16, ups_name: &str) -> NutPollOutcome {
    if !UpsConfig::is_valid_ups_name(ups_name) {
        return NutPollOutcome::Unreachable(format!("invalid ups_name '{ups_name}'"));
    }
    let addr = format!("{host}:{port}");
    let stream = match tokio::time::timeout(NUT_CONNECT_TIMEOUT, TcpStream::connect(&addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return NutPollOutcome::Unreachable(format!("connect {addr}: {e}")),
        Err(_) => return NutPollOutcome::Unreachable(format!("connect {addr}: timed out")),
    };
    let (read_half, mut write_half) = stream.into_split();
    let cmd = format!("LIST VAR {ups_name}\n");
    if let Err(e) = tokio::time::timeout(NUT_IO_TIMEOUT, write_half.write_all(cmd.as_bytes())).await
    {
        return NutPollOutcome::Unreachable(format!("write failed: {e}"));
    }

    let mut reader = BufReader::new(read_half);
    let mut vars = BTreeMap::new();
    let mut saw_begin = false;
    let mut buf = Vec::with_capacity(256);

    for _ in 0..MAX_NUT_LINES {
        buf.clear();
        let read_res =
            tokio::time::timeout(NUT_IO_TIMEOUT, reader.read_until(b'\n', &mut buf)).await;
        match read_res {
            Ok(Ok(0)) => break,
            Ok(Ok(_)) => {
                if buf.len() > MAX_NUT_LINE_BYTES {
                    return NutPollOutcome::Unreachable("NUT response line too long".to_owned());
                }
                let line = String::from_utf8_lossy(&buf)
                    .trim_end_matches(['\r', '\n'])
                    .to_owned();
                if let Some(err) = line.strip_prefix("ERR ") {
                    let code = err.trim();
                    if code.eq_ignore_ascii_case("DATA-STALE") {
                        let _ = write_half.write_all(b"LOGOUT\n").await;
                        return NutPollOutcome::Stale;
                    }
                    let _ = write_half.write_all(b"LOGOUT\n").await;
                    return NutPollOutcome::Unreachable(format!("NUT error: {code}"));
                }
                if line.starts_with("BEGIN LIST VAR ") {
                    saw_begin = true;
                    continue;
                }
                if line.starts_with("END LIST VAR ") {
                    let _ = write_half.write_all(b"LOGOUT\n").await;
                    return NutPollOutcome::Ok(UpsReading::from_vars(&vars));
                }
                if saw_begin && let Some((k, v)) = parse_nut_var_line(&line) {
                    vars.insert(k, v);
                }
            }
            Ok(Err(e)) => return NutPollOutcome::Unreachable(format!("read failed: {e}")),
            Err(_) => return NutPollOutcome::Unreachable("NUT read timed out".to_owned()),
        }
    }

    let _ = write_half.write_all(b"LOGOUT\n").await;
    if saw_begin && !vars.is_empty() {
        NutPollOutcome::Ok(UpsReading::from_vars(&vars))
    } else {
        NutPollOutcome::Unreachable("incomplete NUT LIST VAR response".to_owned())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpsAction {
    UnloadAndNotify {
        /// True only on the first attempt of an outage so `ntfy` and `ups_on_battery` audit
        /// fire strictly once per outage even when unload retries every 15 s.
        announce: bool,
        battery_charge: Option<u8>,
        runtime_secs: Option<u64>,
        load_pct: Option<u8>,
    },
    ShutdownAndNotify {
        /// True only on the first shutdown trigger of an outage so urgent `ntfy` pages and
        /// `ups_auto_shutdown` audit entries fire strictly once per outage even when shutdown
        /// retries every 15 s while an OS/firmware upgrade finishes.
        announce: bool,
        reason: String,
        battery_charge: Option<u8>,
        runtime_secs: Option<u64>,
    },
    NotifyRestored {
        will_resume: bool,
        settle_secs: u64,
    },
    ResumeUnloaded {
        groups: Vec<String>,
        services: Vec<String>,
    },
}

#[derive(Clone, Debug, Default)]
pub struct UpsRuntimeState {
    pub connection_state: String,
    pub last_poll_at: Option<u64>,
    pub last_error: Option<String>,
    pub last_reading: Option<UpsReading>,
    pub on_battery_since: Option<Instant>,
    pub on_battery_since_ms: Option<u64>,
    pub outage_announced: bool,
    pub unload_in_flight: bool,
    pub unloaded_for_outage: bool,
    pub unload_retry_after: Option<Instant>,
    pub shutdown_announced: bool,
    pub shutdown_triggered: bool,
    pub shutdown_retry_after: Option<Instant>,
    pub restored_at: Option<Instant>,
    pub unloaded_groups: Vec<String>,
    pub unloaded_services: Vec<String>,
    pub last_event: Option<String>,
}

/// Pure deterministic state transition for one NUT poll result.
pub fn process_poll(
    st: &mut UpsRuntimeState,
    cfg: &UpsConfig,
    outcome: NutPollOutcome,
    now: Instant,
    now_ms: u64,
) -> Vec<UpsAction> {
    let mut actions = Vec::new();
    if !cfg.enabled {
        st.connection_state = "disabled".to_owned();
        return actions;
    }
    st.last_poll_at = Some(now_ms);

    match outcome {
        NutPollOutcome::Stale => {
            st.connection_state = "stale".to_owned();
            st.last_error = Some("NUT reported DATA-STALE (USB HID reconnecting)".to_owned());
            // Never trigger unload/shutdown or cancel an active outage on a stale blip.
            return actions;
        }
        NutPollOutcome::Unreachable(err) => {
            st.connection_state = "unreachable".to_owned();
            st.last_error = Some(err);
            return actions;
        }
        NutPollOutcome::Ok(reading) => {
            st.connection_state = "ok".to_owned();
            st.last_error = None;

            if reading.on_battery || reading.forced_shutdown {
                // Mains dropped again — cancel any pending restore settle timer.
                st.restored_at = None;
                let since = *st.on_battery_since.get_or_insert(now);
                if st.on_battery_since_ms.is_none() {
                    st.on_battery_since_ms = Some(now_ms);
                }
                let elapsed = now.saturating_duration_since(since);

                if !st.unloaded_for_outage
                    && !st.unload_in_flight
                    && st.unload_retry_after.is_none_or(|until| now >= until)
                    && elapsed >= cfg.debounce()
                {
                    let announce = !st.outage_announced;
                    st.outage_announced = true;
                    st.unloaded_for_outage = true;
                    st.unload_retry_after = None;
                    st.last_event = Some("on battery: unloading workloads".to_owned());
                    actions.push(UpsAction::UnloadAndNotify {
                        announce,
                        battery_charge: reading.battery_charge,
                        runtime_secs: reading.battery_runtime_secs,
                        load_pct: reading.load_pct,
                    });
                }

                if !st.shutdown_triggered
                    && st.shutdown_retry_after.is_none_or(|until| now >= until)
                {
                    let low_charge = cfg.low_battery_pct > 0
                        && reading
                            .battery_charge
                            .is_some_and(|c| c <= cfg.low_battery_pct);
                    let reason = if reading.forced_shutdown {
                        Some("UPS signaled forced shutdown (FSD)".to_owned())
                    } else if reading.low_battery {
                        Some("UPS signaled low battery (LB)".to_owned())
                    } else if low_charge {
                        Some(format!(
                            "UPS battery reached {}% (<= {}% threshold)",
                            reading.battery_charge.unwrap_or(0),
                            cfg.low_battery_pct
                        ))
                    } else if cfg.shutdown_after_seconds > 0
                        && elapsed >= Duration::from_secs(cfg.shutdown_after_seconds)
                    {
                        Some(format!(
                            "on battery for {}s (threshold {}s)",
                            elapsed.as_secs(),
                            cfg.shutdown_after_seconds
                        ))
                    } else {
                        None
                    };
                    if let Some(reason) = reason {
                        let announce = !st.shutdown_announced;
                        st.shutdown_announced = true;
                        st.shutdown_triggered = true;
                        st.shutdown_retry_after = None;
                        st.last_event = Some(format!("auto-shutdown triggered: {reason}"));
                        actions.push(UpsAction::ShutdownAndNotify {
                            announce,
                            reason,
                            battery_charge: reading.battery_charge,
                            runtime_secs: reading.battery_runtime_secs,
                        });
                    }
                }
            } else if reading.on_line {
                let was_on_battery = st.on_battery_since.is_some();
                st.on_battery_since = None;
                st.on_battery_since_ms = None;
                st.outage_announced = false;
                st.unload_retry_after = None;
                st.shutdown_announced = false;
                st.shutdown_triggered = false;
                st.shutdown_retry_after = None;

                let had_unload_activity = st.unloaded_for_outage
                    || st.unload_in_flight
                    || !st.unloaded_groups.is_empty()
                    || !st.unloaded_services.is_empty();

                if was_on_battery && had_unload_activity {
                    let will_resume = cfg.on_restore == UpsRestoreMode::ResumeLast;
                    st.last_event = Some(if will_resume {
                        format!(
                            "mains restored: waiting {}s before resuming unloaded workloads",
                            cfg.restore_settle().as_secs()
                        )
                    } else {
                        "mains restored: staying idle".to_owned()
                    });
                    actions.push(UpsAction::NotifyRestored {
                        will_resume,
                        settle_secs: cfg.restore_settle().as_secs(),
                    });
                    if will_resume {
                        st.restored_at = Some(now);
                    } else {
                        st.unloaded_for_outage = false;
                        st.unloaded_groups.clear();
                        st.unloaded_services.clear();
                    }
                } else if reading.low_battery && st.restored_at.is_some() {
                    // Post-outage `"OL LB CHRG"`: keep pushing the settle window forward while
                    // the UPS still asserts low battery so we never drain `unloaded_*` into a
                    // blocked `resume_for_ups` task.
                    st.restored_at = Some(now);
                } else if !reading.low_battery
                    && !st.unload_in_flight
                    && let Some(restored_at) = st.restored_at
                    && now.saturating_duration_since(restored_at) >= cfg.restore_settle()
                {
                    st.restored_at = None;
                    st.unloaded_for_outage = false;
                    let groups = std::mem::take(&mut st.unloaded_groups);
                    let services = std::mem::take(&mut st.unloaded_services);
                    if !groups.is_empty() || !services.is_empty() {
                        st.last_event = Some(format!(
                            "mains stable: resuming {} group(s), {} service(s)",
                            groups.len(),
                            services.len()
                        ));
                        actions.push(UpsAction::ResumeUnloaded { groups, services });
                    }
                }
            }

            st.last_reading = Some(reading);
        }
    }

    actions
}

use crate::util::now_millis;

struct ResetAtomicOnDrop(Arc<AtomicBool>);

impl Drop for ResetAtomicOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct UnloadInFlightGuard(Arc<Mutex<UpsRuntimeState>>);

impl Drop for UnloadInFlightGuard {
    fn drop(&mut self) {
        let mut st = self.0.lock().unwrap_or_else(|e| e.into_inner());
        st.unload_in_flight = false;
    }
}

/// Shared runtime state for `GET /api/ups` and background NUT supervision.
pub struct UpsManager {
    config: UpsConfig,
    state: Arc<Mutex<UpsRuntimeState>>,
    shutdown_in_flight: Arc<AtomicBool>,
}

impl UpsManager {
    pub fn new(config: UpsConfig) -> Self {
        let initial_conn = if config.enabled {
            "starting"
        } else {
            "disabled"
        };
        Self {
            config,
            state: Arc::new(Mutex::new(UpsRuntimeState {
                connection_state: initial_conn.to_owned(),
                ..UpsRuntimeState::default()
            })),
            shutdown_in_flight: Arc::new(AtomicBool::new(false)),
        }
    }

    fn is_shutdown_executing_locked(&self, st: &UpsRuntimeState) -> bool {
        self.shutdown_in_flight.load(Ordering::Acquire) || st.shutdown_triggered
    }

    /// True ONLY when an emergency UPS shutdown is actively dispatching or executing (NOT while
    /// a shutdown failed to start and is waiting for a retry cooldown).
    /// Used to enforce single-owner UPS lease semantics without suppressing best-effort
    /// unloads while a maintenance upgrade is finishing.
    pub fn is_shutdown_executing(&self) -> bool {
        if self.shutdown_in_flight.load(Ordering::Acquire) {
            return true;
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.shutdown_triggered
    }

    fn try_begin_unload(&self) -> Option<UnloadInFlightGuard> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.unload_in_flight || self.is_shutdown_executing_locked(&st) {
            return None;
        }
        st.unload_in_flight = true;
        Some(UnloadInFlightGuard(self.state.clone()))
    }

    fn try_begin_shutdown(&self) -> Option<ResetAtomicOnDrop> {
        self.shutdown_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| ResetAtomicOnDrop(self.shutdown_in_flight.clone()))
    }

    /// True when UPS monitoring is enabled and an outage, emergency unload, or emergency shutdown
    /// is currently active. Used by on-demand hotswap to avoid waking GPUs on battery power.
    pub fn is_outage_blocking(&self) -> bool {
        if !self.config.enabled {
            return false;
        }
        if self.is_shutdown_executing() {
            return true;
        }
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.on_battery_since.is_some()
            || s.unload_in_flight
            || s.last_reading
                .as_ref()
                .is_some_and(|r| r.on_battery || r.low_battery || r.forced_shutdown)
    }

    /// Atomically check whether an outage is blocking launches and, if so, re-queue any unstarted
    /// groups/services onto `UpsRuntimeState` so they are not lost after `process_poll` drained
    /// them. Deliberately does NOT set `unloaded_for_outage = true` so a new blackout still fires
    /// `UpsAction::UnloadAndNotify` once its debounce window elapses.
    pub(crate) fn try_requeue_for_outage(&self, groups: &[String], services: &[String]) -> bool {
        if !self.config.enabled {
            return false;
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let blocking = self.is_shutdown_executing_locked(&st)
            || st.on_battery_since.is_some()
            || st.unload_in_flight
            || st
                .last_reading
                .as_ref()
                .is_some_and(|r| r.on_battery || r.low_battery || r.forced_shutdown);
        if !blocking {
            return false;
        }
        for g in groups {
            if !st.unloaded_groups.contains(g) {
                st.unloaded_groups.push(g.clone());
            }
        }
        for s in services {
            if !st.unloaded_services.contains(s) {
                st.unloaded_services.push(s.clone());
            }
        }
        // If we are on mains (e.g. `"OL LB CHRG"`) with no active battery-outage timer, re-arm
        // `restored_at` so re-queued workloads are guaranteed a future restore pass once LB clears.
        if st.on_battery_since.is_none()
            && self.config.on_restore == UpsRestoreMode::ResumeLast
            && (!st.unloaded_groups.is_empty() || !st.unloaded_services.is_empty())
        {
            st.restored_at.get_or_insert_with(Instant::now);
        }
        true
    }

    #[cfg(test)]
    pub(crate) fn set_reading_for_test(&self, reading: UpsReading) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if reading.on_battery && s.on_battery_since.is_none() {
            s.on_battery_since = Some(Instant::now());
        } else if !reading.on_battery {
            s.on_battery_since = None;
        }
        s.last_reading = Some(reading);
    }

    pub fn snapshot(&self) -> Value {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let now = Instant::now();
        let on_battery_secs = s
            .on_battery_since
            .map(|t| now.saturating_duration_since(t).as_secs());
        let shutdown_in_seconds = match (on_battery_secs, self.config.shutdown_after_seconds) {
            (Some(elapsed), thresh) if thresh > 0 && !s.shutdown_triggered => {
                Some(thresh.saturating_sub(elapsed))
            }
            _ => None,
        };
        let shutdown_retry_in_seconds = s
            .shutdown_retry_after
            .and_then(|until| until.checked_duration_since(now))
            .map(|d| d.as_secs().max(1));
        let restore_in_seconds = s.restored_at.map(|t| {
            self.config
                .restore_settle()
                .as_secs()
                .saturating_sub(now.saturating_duration_since(t).as_secs())
        });
        let status_label = Self::status_label_for(&s);

        json!({
            "enabled": self.config.enabled,
            "host": self.config.host,
            "port": self.config.port,
            "ups_name": self.config.ups_name,
            "connection_state": s.connection_state,
            "status_label": status_label,
            "raw_status": s.last_reading.as_ref().map(|r| &r.raw_status),
            "on_line": s.last_reading.as_ref().map(|r| r.on_line),
            "on_battery": s.last_reading.as_ref().map(|r| r.on_battery),
            "low_battery": s.last_reading.as_ref().map(|r| r.low_battery),
            "charging": s.last_reading.as_ref().map(|r| r.charging),
            "discharging": s.last_reading.as_ref().map(|r| r.discharging),
            "battery_charge": s.last_reading.as_ref().and_then(|r| r.battery_charge),
            "battery_runtime_secs": s.last_reading.as_ref().and_then(|r| r.battery_runtime_secs),
            "load_pct": s.last_reading.as_ref().and_then(|r| r.load_pct),
            "realpower_nominal_w": s.last_reading.as_ref().and_then(|r| r.realpower_nominal_w),
            "estimated_load_w": s.last_reading.as_ref().and_then(|r| r.estimated_load_w),
            "input_voltage": s.last_reading.as_ref().and_then(|r| r.input_voltage),
            "output_voltage": s.last_reading.as_ref().and_then(|r| r.output_voltage),
            "model": s.last_reading.as_ref().and_then(|r| r.model.as_deref()),
            "on_battery_since": s.on_battery_since_ms,
            "on_battery_seconds": on_battery_secs,
            "shutdown_in_seconds": shutdown_in_seconds,
            "shutdown_retry_in_seconds": shutdown_retry_in_seconds,
            "restore_in_seconds": restore_in_seconds,
            "unload_in_flight": s.unload_in_flight,
            "unloaded_for_outage": s.unloaded_for_outage && !s.unload_in_flight,
            "shutdown_triggered": s.shutdown_triggered,
            "unloaded_groups": s.unloaded_groups,
            "unloaded_services": s.unloaded_services,
            "last_poll_at": s.last_poll_at,
            "last_event": s.last_event,
            "last_error": s.last_error,
            "policy": {
                "poll_interval_seconds": self.config.poll_interval().as_secs(),
                "debounce_seconds": self.config.debounce().as_secs(),
                "unload_on_battery": self.config.unload_on_battery,
                "shutdown_after_seconds": self.config.shutdown_after_seconds,
                "low_battery_pct": self.config.low_battery_pct,
                "on_restore": self.config.on_restore.as_str(),
                "restore_settle_seconds": self.config.restore_settle().as_secs(),
            }
        })
    }

    fn status_label_for(s: &UpsRuntimeState) -> String {
        match s.connection_state.as_str() {
            "disabled" => "Disabled".to_owned(),
            "stale" => "Reconnecting (Data Stale)".to_owned(),
            "unreachable" => "Unreachable".to_owned(),
            "starting" => "Connecting…".to_owned(),
            _ => s
                .last_reading
                .as_ref()
                .map_or_else(|| "Unknown".to_owned(), |r| r.status_label.clone()),
        }
    }

    /// Compact live summary mirrored into `metrics::Store` for SSE ticks and Overview KPIs.
    pub fn live_summary(&self) -> crate::metrics::UpsLiveSummary {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner()).clone();
        crate::metrics::UpsLiveSummary {
            connection_state: s.connection_state.clone(),
            status_label: Self::status_label_for(&s),
            model: s.last_reading.as_ref().and_then(|r| r.model.clone()),
            on_battery: s.last_reading.as_ref().map(|r| r.on_battery),
            low_battery: s.last_reading.as_ref().map(|r| r.low_battery),
            load_pct: s.last_reading.as_ref().and_then(|r| r.load_pct),
            realpower_nominal_w: s.last_reading.as_ref().and_then(|r| r.realpower_nominal_w),
            estimated_load_w: s
                .last_reading
                .as_ref()
                .and_then(|r| r.estimated_load_w.map(f64::from)),
            battery_charge: s.last_reading.as_ref().and_then(|r| r.battery_charge),
            last_poll_at: s.last_poll_at,
        }
    }

    pub fn apply_poll(&self, outcome: NutPollOutcome, now: Instant, now_ms: u64) -> Vec<UpsAction> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        process_poll(&mut st, &self.config, outcome, now, now_ms)
    }

    /// Atomically publish the result of an in-flight UPS unload and release `unload_in_flight`.
    ///
    /// - If utility mains already returned while the unload was running:
    ///   - in `resume_last` mode (`restored_at.is_some()`), record what was stopped so the next
    ///     poll emits `ResumeUnloaded` with the full list;
    ///   - in `stay_idle` mode (`restored_at.is_none()`), discard the list so nothing is orphaned.
    /// - If emergency shutdown took over during the unload, skip retry scheduling.
    pub fn finish_unload(&self, res: quiet_hours::UpsUnloadResult, shutdown_aborted: bool) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let stopped_services_count = res.stopped_services.len();
        let mains_restored = st.on_battery_since.is_none()
            && st
                .last_reading
                .as_ref()
                .is_some_and(|r| r.on_line && !r.on_battery && !r.forced_shutdown);

        if !mains_restored || st.restored_at.is_some() {
            for g in res.stopped_groups {
                if !st.unloaded_groups.contains(&g) {
                    st.unloaded_groups.push(g);
                }
            }
            for svc in res.stopped_services {
                if !st.unloaded_services.contains(&svc) {
                    st.unloaded_services.push(svc);
                }
            }
        }

        if shutdown_aborted || self.is_shutdown_executing_locked(&st) {
            if st.unloaded_groups.is_empty() && st.unloaded_services.is_empty() {
                st.unloaded_for_outage = false;
            }
        } else if !mains_restored {
            if res.had_errors {
                st.unloaded_for_outage = false;
                st.unload_retry_after = Some(Instant::now() + SHUTDOWN_RETRY_COOLDOWN);
                st.last_event = Some(format!(
                    "on battery: unload incomplete (stopped {} group(s), {} service(s)); retrying in {}s",
                    res.stopped_total_groups,
                    stopped_services_count,
                    SHUTDOWN_RETRY_COOLDOWN.as_secs()
                ));
            } else if !res.had_active_workloads {
                st.last_event =
                    Some("on battery: cluster already idle (no active workloads)".to_owned());
            } else {
                st.last_event = Some(format!(
                    "on battery: unloaded {} group(s), {} service(s)",
                    res.stopped_total_groups, stopped_services_count
                ));
            }
        }

        st.unload_in_flight = false;
    }

    #[cfg(test)]
    pub fn schedule_unload_retry(&self, retry_after: Instant, event: String) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.unloaded_for_outage = false;
        st.unload_retry_after = Some(retry_after);
        st.last_event = Some(event);
    }

    pub fn set_last_event(&self, event: String) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.last_event = Some(event);
    }

    /// Clear `shutdown_triggered` after a failed shutdown dispatch and arm a short retry cooldown
    /// so a transient conflict (e.g. an in-flight control op) never permanently disables shutdown
    /// for the rest of the outage.
    pub fn schedule_shutdown_retry(&self, retry_after: Instant, event: String) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.shutdown_triggered = false;
        st.shutdown_retry_after = Some(retry_after);
        st.last_event = Some(event);
    }
}

/// Long-lived supervised background task polling NUT and dispatching battery protection actions.
///
/// The poll loop NEVER awaits slow unload, resume, or outbound notification work inline: every
/// action is dispatched onto an independent task so NUT polling continues uninterrupted and
/// emergency `LB` / `FSD` / `low_battery_pct` / timer shutdowns are evaluated on every tick
/// regardless of whether a best-effort unload is still draining.
pub async fn supervise(app: Arc<App>) {
    if !app.config.ups.enabled {
        // Sleep cleanly so `spawn_supervised` does not spin when `[ups]` is disabled.
        std::future::pending::<()>().await;
        return;
    }
    let interval = app.config.ups.poll_interval();
    loop {
        let outcome = poll_nut_vars(
            &app.config.ups.host,
            app.config.ups.port,
            &app.config.ups.ups_name,
        )
        .await;
        let poll_ms = now_millis();
        let point = match &outcome {
            NutPollOutcome::Ok(r) => Some(crate::metrics::UpsPoint {
                at: poll_ms,
                load_w: r.estimated_load_w.map(f64::from),
                load_pct: r.load_pct,
                battery_charge: r.battery_charge,
                on_battery: r.on_battery,
            }),
            _ => None,
        };
        let actions = app.ups.apply_poll(outcome, Instant::now(), poll_ms);
        app.store.record_ups_sample(app.ups.live_summary(), point);
        for action in actions {
            let _ = dispatch_ups_action(&app, action);
        }
        tokio::time::sleep(interval).await;
    }
}

/// Single non-blocking dispatcher for all [`UpsAction`] variants used by [`supervise`] (and
/// tests via [`dispatch_and_wait`]). Spawns every slow unload/shutdown/notification/resume task
/// independently so NUT polling never stalls and emergency shutdowns are never delayed.
pub(crate) fn dispatch_ups_action(
    app: &Arc<App>,
    action: UpsAction,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut handles = Vec::new();
    match action {
        UpsAction::UnloadAndNotify {
            announce,
            battery_charge,
            runtime_secs,
            load_pct,
        } => {
            if announce {
                let app_ann = app.clone();
                handles.push(tokio::spawn(async move {
                    announce_on_battery(&app_ann, battery_charge, runtime_secs, load_pct).await;
                }));
            }
            if app.config.ups.unload_on_battery
                && let Some(guard) = app.ups.try_begin_unload()
            {
                let app_unload = app.clone();
                handles.push(tokio::spawn(async move {
                    let _guard = guard;
                    run_ups_unload(&app_unload).await;
                }));
            }
        }
        UpsAction::ShutdownAndNotify {
            announce,
            reason,
            battery_charge,
            runtime_secs,
        } => {
            if let Some(guard) = app.ups.try_begin_shutdown() {
                let app_sd = app.clone();
                handles.push(tokio::spawn(async move {
                    let _guard = guard;
                    run_ups_shutdown(&app_sd, announce, reason, battery_charge, runtime_secs).await;
                }));
            }
        }
        UpsAction::NotifyRestored {
            will_resume,
            settle_secs,
        } => {
            let app_bg = app.clone();
            handles.push(tokio::spawn(async move {
                notify_mains_restored(&app_bg, will_resume, settle_secs).await;
            }));
        }
        UpsAction::ResumeUnloaded { groups, services } => {
            let app_bg = app.clone();
            handles.push(tokio::spawn(async move {
                run_ups_resume(&app_bg, groups, services).await;
            }));
        }
    }
    handles
}

#[cfg(test)]
pub(crate) async fn dispatch_and_wait(app: &Arc<App>, action: UpsAction) {
    for h in dispatch_ups_action(app, action) {
        let _ = h.await;
    }
}

async fn announce_on_battery(
    app: &Arc<App>,
    battery_charge: Option<u8>,
    runtime_secs: Option<u64>,
    load_pct: Option<u8>,
) {
    let mut detail = format!(
        "UPS {} is ON BATTERY (charge={}%, load={}%, runtime={}s).",
        app.config.ups.ups_name,
        battery_charge.map_or_else(|| "?".into(), |v| v.to_string()),
        load_pct.map_or_else(|| "?".into(), |v| v.to_string()),
        runtime_secs.map_or_else(|| "?".into(), |v| v.to_string()),
    );
    if app.config.ups.unload_on_battery {
        detail.push_str(" Unloading running models & services to extend battery runtime.");
    }
    if app.config.ups.shutdown_after_seconds > 0 {
        detail.push_str(&format!(
            " Auto-shutdown armed in {}s if outage persists.",
            app.config.ups.shutdown_after_seconds
        ));
    }
    tracing::warn!(%detail, "UPS transitioned to on-battery");
    app.record_audit(
        "ups",
        json!({
            "event": "ups_on_battery",
            "ups": app.config.ups.ups_name,
            "battery_charge": battery_charge,
            "runtime_secs": runtime_secs,
            "load_pct": load_pct,
            "unload_on_battery": app.config.ups.unload_on_battery,
        }),
    )
    .await;
    if app.config.notify.on_ups {
        let _ = notify::send(
            &app.config.notify,
            "Chaldea: Sparks on UPS battery",
            "high",
            "battery,warning",
            &detail,
        )
        .await;
    }
}

async fn run_ups_unload(app: &Arc<App>) {
    if app.ups.is_shutdown_executing() {
        return;
    }
    // Best-effort cancel competing jobs (including any long-running control op) so
    // battery draw drops immediately and emergency unload is never blocked.
    let _ = app.control.cancel("ups-monitor");
    let _ = app.catalog.cancel_download("ups-monitor");
    let _ = app.catalog.ignition.cancel(None, "ups-monitor");
    let _ = app.bench.cancel("ups-monitor");
    let _ = app.flare_update.cancel("ups-monitor");
    let res = quiet_hours::unload_for_ups(app).await;
    let shutdown_aborted = app.ups.is_shutdown_executing();
    app.ups.finish_unload(res, shutdown_aborted);
}

async fn run_ups_shutdown(
    app: &Arc<App>,
    announce: bool,
    reason: String,
    battery_charge: Option<u8>,
    runtime_secs: Option<u64>,
) {
    if announce {
        let msg = format!(
            "Shutting down Spark fleet (peers first, controller last): {reason} (charge={}%, runtime={}s).",
            battery_charge.map_or_else(|| "?".into(), |v| v.to_string()),
            runtime_secs.map_or_else(|| "?".into(), |v| v.to_string()),
        );
        tracing::error!(%msg, "UPS auto-shutdown triggered");
        app.record_audit(
            "ups",
            json!({
                "event": "ups_auto_shutdown",
                "ups": app.config.ups.ups_name,
                "reason": reason,
                "battery_charge": battery_charge,
                "runtime_secs": runtime_secs,
            }),
        )
        .await;
        if app.config.notify.on_ups {
            // Fire notification concurrently so an unreachable WAN/ntfy host during a blackout
            // never delays emergency fleet shutdown dispatch.
            let notify_cfg = app.config.notify.clone();
            tokio::spawn(async move {
                let _ = notify::send(
                    &notify_cfg,
                    "Chaldea: Shutting down Sparks (UPS battery)",
                    "urgent",
                    "electric_plug,rotating_light",
                    &msg,
                )
                .await;
            });
        }
    }
    // Best-effort cancel all competing jobs (including long control ops) right before
    // emergency shutdown, then dispatch via the internal UPS emergency path (C1 / H-1 / H-2).
    let _ = app.control.cancel("ups-monitor");
    let _ = app.catalog.cancel_download("ups-monitor");
    let _ = app.catalog.ignition.cancel(None, "ups-monitor");
    let _ = app.bench.cancel("ups-monitor");
    let _ = app.flare_update.cancel("ups-monitor");
    if let Err(err) = maint::request_ups_emergency_shutdown(app).await {
        tracing::error!(error = ?err, "UPS auto-shutdown dispatch failed; will retry");
        app.ups.schedule_shutdown_retry(
            Instant::now() + SHUTDOWN_RETRY_COOLDOWN,
            format!(
                "auto-shutdown dispatch failed (retrying in {}s): {err:?}",
                SHUTDOWN_RETRY_COOLDOWN.as_secs()
            ),
        );
    }
}

async fn notify_mains_restored(app: &Arc<App>, will_resume: bool, settle_secs: u64) {
    let msg = if will_resume {
        format!(
            "Utility mains power restored on UPS {}. Shutdown cancelled; resuming unloaded workloads after {}s of stable power.",
            app.config.ups.ups_name, settle_secs
        )
    } else {
        format!(
            "Utility mains power restored on UPS {}. Shutdown cancelled; cluster remains idle.",
            app.config.ups.ups_name
        )
    };
    tracing::info!(%msg, "UPS mains power restored");
    app.record_audit(
        "ups",
        json!({
            "event": "ups_mains_restored",
            "ups": app.config.ups.ups_name,
            "will_resume": will_resume,
        }),
    )
    .await;
    if app.config.notify.on_ups {
        let _ = notify::send(
            &app.config.notify,
            "Chaldea: UPS mains power restored",
            "default",
            "zap",
            &msg,
        )
        .await;
    }
}

async fn run_ups_resume(app: &Arc<App>, groups: Vec<String>, services: Vec<String>) {
    let summary = quiet_hours::resume_for_ups(app, &groups, &services).await;
    app.ups.set_last_event(summary.clone());
    app.record_audit(
        "ups",
        json!({
            "event": "ups_workloads_resumed",
            "ups": app.config.ups.ups_name,
            "groups": groups,
            "services": services,
            "summary": summary,
        }),
    )
    .await;
    if app.config.notify.on_ups {
        let _ = notify::send(
            &app.config.notify,
            "Chaldea: Resumed workloads after UPS restore",
            "low",
            "sunrise",
            &summary,
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn polls_mock_nut_server_and_handles_data_stale_cleanly() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            // Connection 1: normal OL reading
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut line = String::new();
            let mut reader = BufReader::new(&mut sock);
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(line.trim(), "LIST VAR cyberpower");
            let resp = concat!(
                "BEGIN LIST VAR cyberpower\n",
                "VAR cyberpower ups.status \"OL\"\n",
                "VAR cyberpower battery.charge \"100\"\n",
                "VAR cyberpower battery.runtime \"11425\"\n",
                "VAR cyberpower ups.load \"42\"\n",
                "VAR cyberpower ups.realpower.nominal \"1000\"\n",
                "VAR cyberpower ups.model \"CP1500PFCLCDa\"\n",
                "VAR cyberpower input.voltage \"122.0\"\n",
                "VAR cyberpower output.voltage \"122.0\"\n",
                "END LIST VAR cyberpower\n"
            );
            reader.get_mut().write_all(resp.as_bytes()).await.unwrap();

            // Connection 2: ERR DATA-STALE (e.g. CyberPower USB HID re-enumeration)
            let (mut sock2, _) = listener.accept().await.unwrap();
            let mut line2 = String::new();
            let mut reader2 = BufReader::new(&mut sock2);
            reader2.read_line(&mut line2).await.unwrap();
            reader2
                .get_mut()
                .write_all(b"ERR DATA-STALE\n")
                .await
                .unwrap();
        });

        let ok = poll_nut_vars("127.0.0.1", port, "cyberpower").await;
        match ok {
            NutPollOutcome::Ok(r) => {
                assert!(r.on_line);
                assert!(!r.on_battery);
                assert_eq!(r.battery_charge, Some(100));
                assert_eq!(r.battery_runtime_secs, Some(11425));
                assert_eq!(r.load_pct, Some(42));
                assert_eq!(r.estimated_load_w, Some(420));
                assert_eq!(r.model.as_deref(), Some("CP1500PFCLCDa"));
            }
            other => panic!("expected Ok reading, got {other:?}"),
        }

        let stale = poll_nut_vars("127.0.0.1", port, "cyberpower").await;
        assert_eq!(stale, NutPollOutcome::Stale);

        server.await.unwrap();
    }

    fn reading_with(status: &str, charge: u8) -> UpsReading {
        let mut vars = BTreeMap::new();
        vars.insert("ups.status".into(), status.into());
        vars.insert("battery.charge".into(), charge.to_string());
        vars.insert("battery.runtime".into(), "900".into());
        vars.insert("ups.load".into(), "35".into());
        vars.insert("ups.realpower.nominal".into(), "1000".into());
        UpsReading::from_vars(&vars)
    }

    #[test]
    fn state_machine_debounces_ignores_stale_unloads_shuts_down_and_resumes_on_restore() {
        let cfg = UpsConfig {
            enabled: true,
            debounce_seconds: 10,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            on_restore: UpsRestoreMode::ResumeLast,
            restore_settle_seconds: 60,
            ..UpsConfig::default()
        };
        let t0 = Instant::now();
        let mut st = UpsRuntimeState::default();

        // 1. Normal OL -> no action.
        assert!(
            process_poll(
                &mut st,
                &cfg,
                NutPollOutcome::Ok(reading_with("OL", 100)),
                t0,
                1000
            )
            .is_empty()
        );

        // 2. DATA-STALE blip NEVER triggers unload or shutdown.
        assert!(
            process_poll(
                &mut st,
                &cfg,
                NutPollOutcome::Stale,
                t0 + Duration::from_secs(5),
                6000
            )
            .is_empty()
        );
        assert_eq!(st.connection_state, "stale");
        assert!(!st.unloaded_for_outage);

        // 3. Transition to OB at t=10s -> debounced (not unloaded yet at t=15s).
        assert!(
            process_poll(
                &mut st,
                &cfg,
                NutPollOutcome::Ok(reading_with("OB DISCHRG", 95)),
                t0 + Duration::from_secs(10),
                11000
            )
            .is_empty()
        );
        assert!(
            process_poll(
                &mut st,
                &cfg,
                NutPollOutcome::Ok(reading_with("OB DISCHRG", 94)),
                t0 + Duration::from_secs(15),
                16000
            )
            .is_empty()
        );

        // 4. Sustained OB at t=20s (elapsed=10s >= debounce) -> triggers UnloadAndNotify once.
        let acts = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OB DISCHRG", 92)),
            t0 + Duration::from_secs(20),
            21000,
        );
        assert!(matches!(
            acts.as_slice(),
            [UpsAction::UnloadAndNotify { .. }]
        ));
        st.unloaded_groups = vec!["glm53f".to_owned()];

        // 5. Mains returns at t=100s (before 5m shutdown) -> NotifyRestored, waiting 60s settle.
        let acts = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OL CHRG", 88)),
            t0 + Duration::from_secs(100),
            101_000,
        );
        assert!(matches!(
            acts.as_slice(),
            [UpsAction::NotifyRestored {
                will_resume: true,
                settle_secs: 60
            }]
        ));
        assert!(!st.shutdown_triggered);

        // 6. At t=160s (60s of continuous OL) -> ResumeUnloaded fires.
        let acts = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OL CHRG", 92)),
            t0 + Duration::from_secs(160),
            161_000,
        );
        assert_eq!(
            acts,
            vec![UpsAction::ResumeUnloaded {
                groups: vec!["glm53f".to_owned()],
                services: vec![],
            }]
        );

        // 7. New outage reaching 300s (5m) triggers ShutdownAndNotify once.
        let _ = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OB DISCHRG", 90)),
            t0 + Duration::from_secs(200),
            201_000,
        );
        let _ = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OB DISCHRG", 85)),
            t0 + Duration::from_secs(210),
            211_000,
        );
        let acts = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OB DISCHRG", 60)),
            t0 + Duration::from_secs(500),
            501_000,
        );
        assert!(matches!(
            acts.as_slice(),
            [UpsAction::ShutdownAndNotify { .. }]
        ));
        // Repeated poll does not double-fire shutdown.
        assert!(
            process_poll(
                &mut st,
                &cfg,
                NutPollOutcome::Ok(reading_with("OB DISCHRG", 58)),
                t0 + Duration::from_secs(510),
                511_000,
            )
            .is_empty()
        );
    }

    #[test]
    fn low_battery_threshold_triggers_immediate_shutdown_before_five_minutes() {
        let cfg = UpsConfig {
            enabled: true,
            debounce_seconds: 10,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            ..UpsConfig::default()
        };
        let t0 = Instant::now();
        let mut st = UpsRuntimeState::default();
        let acts = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OB LB", 18)),
            t0,
            1000,
        );
        assert!(matches!(
            acts.as_slice(),
            [UpsAction::ShutdownAndNotify { .. }]
        ));
    }

    #[test]
    fn timer_disabled_still_honors_fsd_lb_and_low_charge_and_retries_after_dispatch_failure() {
        // 1. `shutdown_after_seconds = 0` disables ONLY the timer; FSD, LB, and low_battery_pct still trigger.
        let cfg = UpsConfig {
            enabled: true,
            debounce_seconds: 10,
            shutdown_after_seconds: 0,
            low_battery_pct: 20,
            ..UpsConfig::default()
        };
        let t0 = Instant::now();
        let mut st = UpsRuntimeState::default();
        // Long OB at 60% charge does NOT trigger timer shutdown when shutdown_after_seconds = 0.
        let _ = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OB", 80)),
            t0,
            1000,
        );
        let _ = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OB", 70)),
            t0 + Duration::from_secs(15),
            16_000,
        );
        assert!(
            process_poll(
                &mut st,
                &cfg,
                NutPollOutcome::Ok(reading_with("OB", 60)),
                t0 + Duration::from_secs(900),
                901_000,
            )
            .is_empty(),
            "timer-only OB must not shut down when shutdown_after_seconds = 0"
        );
        // Dropping to <= low_battery_pct (19%) triggers shutdown immediately.
        let acts = process_poll(
            &mut st,
            &cfg,
            NutPollOutcome::Ok(reading_with("OB", 19)),
            t0 + Duration::from_secs(910),
            911_000,
        );
        assert!(matches!(
            acts.as_slice(),
            [UpsAction::ShutdownAndNotify { .. }]
        ));

        // FSD also triggers even when both shutdown_after_seconds = 0 and low_battery_pct = 0.
        let cfg_zero = UpsConfig {
            enabled: true,
            debounce_seconds: 10,
            shutdown_after_seconds: 0,
            low_battery_pct: 0,
            ..UpsConfig::default()
        };
        let mut st_fsd = UpsRuntimeState::default();
        let acts_fsd = process_poll(
            &mut st_fsd,
            &cfg_zero,
            NutPollOutcome::Ok(reading_with("OB FSD", 50)),
            t0,
            1000,
        );
        assert!(matches!(
            acts_fsd.as_slice(),
            [UpsAction::ShutdownAndNotify { .. }]
        ));

        // LB also triggers when both shutdown_after_seconds = 0 and low_battery_pct = 0.
        let mut st_lb = UpsRuntimeState::default();
        let acts_lb = process_poll(
            &mut st_lb,
            &cfg_zero,
            NutPollOutcome::Ok(reading_with("OB LB", 50)),
            t0,
            1000,
        );
        assert!(matches!(
            acts_lb.as_slice(),
            [UpsAction::ShutdownAndNotify { .. }]
        ));

        // 2. Failed shutdown dispatch clears `shutdown_triggered` with retry cooldown and retries
        //    cleanly without re-announcing urgent ntfy/audit (B1.2.1).
        let mgr = UpsManager::new(cfg);
        let first = mgr.apply_poll(NutPollOutcome::Ok(reading_with("OB LB", 15)), t0, 1000);
        assert!(matches!(
            first.as_slice(),
            [UpsAction::ShutdownAndNotify { announce: true, .. }]
        ));
        mgr.schedule_shutdown_retry(
            t0 + Duration::from_secs(15),
            "transient conflict".to_owned(),
        );
        // Before cooldown expires -> no spam ShutdownAndNotify retry.
        let during_cooldown = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OB LB", 14)),
            t0 + Duration::from_secs(10),
            11_000,
        );
        assert!(
            !during_cooldown
                .iter()
                .any(|a| matches!(a, UpsAction::ShutdownAndNotify { .. })),
            "must not retry shutdown before cooldown expires: {during_cooldown:?}"
        );
        // After cooldown expires -> retries shutdown with `announce: false`!
        let retry = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OB LB", 13)),
            t0 + Duration::from_secs(16),
            17_000,
        );
        assert!(matches!(
            retry.as_slice(),
            [UpsAction::ShutdownAndNotify {
                announce: false,
                ..
            }]
        ));
        // Mains restore resets `shutdown_announced` so a future outage announces cleanly again.
        let _ = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL", 50)),
            t0 + Duration::from_secs(30),
            31_000,
        );
        let next_outage = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OB LB", 12)),
            t0 + Duration::from_secs(60),
            61_000,
        );
        assert!(matches!(
            next_outage.as_slice(),
            [UpsAction::ShutdownAndNotify { announce: true, .. }]
        ));
    }

    #[test]
    fn outage_announcement_fires_once_across_unload_retries_and_resets_on_restore() {
        let cfg = UpsConfig {
            enabled: true,
            debounce_seconds: 0,
            shutdown_after_seconds: 300,
            ..UpsConfig::default()
        };
        let mgr = UpsManager::new(cfg);
        let t0 = Instant::now();
        let ob = reading_with("OB DISCHRG", 92);

        // First on-battery poll announces AND attempts unload (`announce: true`).
        let first = mgr.apply_poll(NutPollOutcome::Ok(ob.clone()), t0, 1000);
        assert!(matches!(
            first.as_slice(),
            [UpsAction::UnloadAndNotify { announce: true, .. }]
        ));

        // Simulate failed/partial unload retry: re-arms unload, MUST NOT re-announce (`announce: false`).
        mgr.schedule_unload_retry(t0 + Duration::from_secs(15), "partial unload".to_owned());
        let retry = mgr.apply_poll(
            NutPollOutcome::Ok(ob.clone()),
            t0 + Duration::from_secs(16),
            17_000,
        );
        assert!(matches!(
            retry.as_slice(),
            [UpsAction::UnloadAndNotify {
                announce: false,
                ..
            }]
        ));

        // Mains restore resets `outage_announced` so a brand-new outage announces cleanly again.
        let _ = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL", 95)),
            t0 + Duration::from_secs(30),
            31_000,
        );
        let second_outage =
            mgr.apply_poll(NutPollOutcome::Ok(ob), t0 + Duration::from_secs(60), 61_000);
        assert!(matches!(
            second_outage.as_slice(),
            [UpsAction::UnloadAndNotify { announce: true, .. }]
        ));
    }

    #[tokio::test]
    async fn ups_unload_distinguishes_idle_cluster_from_probe_failure() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("chaldea-ups-idle-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let fail_flag = dir.join("fail-ls");
        let eph_flag = dir.join("ephemeral-running");
        let fake_flare = dir.join("fake-flare");
        let idle_ls = serde_json::json!({
            "cluster": "sparks",
            "saved": [],
            "nodes": [{"name": "spark-0", "reachable": true, "groups": []}]
        });
        let eph_ls = serde_json::json!({
            "cluster": "sparks",
            "saved": [],
            "nodes": [{
                "name": "spark-0",
                "reachable": true,
                "groups": [{"id": "g-eph", "name": "adhoc-run", "running": true, "rank": 0}]
            }]
        });
        std::fs::write(
            &fake_flare,
            format!(
                "#!/bin/sh\nif [ \"$2\" = \"ls\" ]; then\n  if [ -f '{}' ]; then echo 'orbit down' >&2; exit 1; fi\n  if [ -f '{}' ]; then\n    cat <<'EOF'\n{eph_ls}\nEOF\n    exit 0\n  fi\n  cat <<'EOF'\n{idle_ls}\nEOF\n  exit 0\nfi\nif [ \"$2\" = \"stop\" ]; then\n  rm -f '{}'\n  exit 0\nfi\nexit 0\n",
                fail_flag.display(),
                eph_flag.display(),
                eph_flag.display(),
            ),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake_flare, perms).unwrap();

        let keys = crate::keys::Keys::open(&dir).unwrap();
        let mut cfg = crate::config::Config::default();
        cfg.ups.enabled = true;
        cfg.ups.unload_on_battery = true;
        let app = Arc::new(crate::api::App::new(
            cfg,
            crate::flare::Flare::cli(fake_flare, Some("sparks".into()), Vec::new()),
            Arc::new(crate::metrics::Store::new()),
            keys,
            None,
            dir.join("state"),
        ));

        // 1. Healthy idle cluster -> reports "cluster already idle", NOT "unloaded 0 group(s)" or retry.
        dispatch_and_wait(
            &app,
            UpsAction::UnloadAndNotify {
                announce: false,
                battery_charge: Some(95),
                runtime_secs: Some(900),
                load_pct: Some(10),
            },
        )
        .await;
        let snap_idle = app.ups.snapshot();
        assert!(
            snap_idle["last_event"]
                .as_str()
                .unwrap_or("")
                .contains("already idle"),
            "idle cluster should report already idle: {snap_idle}"
        );

        // 2. Failing `ls` probe -> reports incomplete unload + retries instead of false success.
        std::fs::write(&fail_flag, "1").unwrap();
        app.invalidate().await;
        dispatch_and_wait(
            &app,
            UpsAction::UnloadAndNotify {
                announce: false,
                battery_charge: Some(90),
                runtime_secs: Some(800),
                load_pct: Some(15),
            },
        )
        .await;
        let snap_fail = app.ups.snapshot();
        assert!(
            snap_fail["last_event"]
                .as_str()
                .unwrap_or("")
                .contains("retrying"),
            "probe failure must schedule retry rather than report unloaded 0: {snap_fail}"
        );
        assert_eq!(snap_fail["unloaded_for_outage"], false);

        // 3. Unsaved/ephemeral running group -> reports "unloaded 1 group(s)" while keeping
        //    `unloaded_groups` saved-only (`[]`) so `resume_last` never tries to start an unsaved group.
        std::fs::remove_file(&fail_flag).unwrap();
        std::fs::write(&eph_flag, "1").unwrap();
        app.invalidate().await;
        dispatch_and_wait(
            &app,
            UpsAction::UnloadAndNotify {
                announce: false,
                battery_charge: Some(88),
                runtime_secs: Some(750),
                load_pct: Some(20),
            },
        )
        .await;
        let snap_eph = app.ups.snapshot();
        assert_eq!(
            snap_eph["last_event"],
            serde_json::json!("on battery: unloaded 1 group(s), 0 service(s)"),
            "ephemeral unload should count stopped group in last_event: {snap_eph}"
        );
        assert_eq!(snap_eph["unloaded_groups"], serde_json::json!([]));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn restore_waits_for_in_flight_unload_before_emitting_resume_and_discards_in_stay_idle() {
        // 1. `resume_last`: mains returns while unload is still in flight; settle elapses while
        //    still in flight -> MUST wait until `finish_unload` records `["g1"]`, then emit
        //    `ResumeUnloaded { groups: ["g1"] }` without stranding `g1`.
        let cfg_resume = UpsConfig {
            enabled: true,
            debounce_seconds: 0,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            on_restore: UpsRestoreMode::ResumeLast,
            restore_settle_seconds: 5,
            ..UpsConfig::default()
        };
        let mgr = UpsManager::new(cfg_resume);
        let t0 = Instant::now();

        let acts_ob = mgr.apply_poll(NutPollOutcome::Ok(reading_with("OB DISCHRG", 90)), t0, 1000);
        assert!(matches!(
            acts_ob.as_slice(),
            [UpsAction::UnloadAndNotify { .. }]
        ));
        let guard = mgr
            .try_begin_unload()
            .expect("unload guard acquired for in-flight unload");

        // Mains returns at t+4s while unload is still stopping `g1`.
        let acts_ol1 = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL CHRG", 88)),
            t0 + Duration::from_secs(4),
            5000,
        );
        assert!(matches!(
            acts_ol1.as_slice(),
            [UpsAction::NotifyRestored {
                will_resume: true,
                settle_secs: 5
            }]
        ));

        // Past settle (t+15s), unload is STILL in flight -> must NOT consume empty list yet!
        let acts_wait = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL CHRG", 90)),
            t0 + Duration::from_secs(15),
            16_000,
        );
        assert!(
            acts_wait.is_empty(),
            "restore must wait while unload is in flight: {acts_wait:?}"
        );

        // Unload finishes stopping `g1` and releases the guard.
        mgr.finish_unload(
            quiet_hours::UpsUnloadResult {
                stopped_groups: vec!["g1".to_owned()],
                stopped_total_groups: 1,
                stopped_services: vec![],
                had_active_workloads: true,
                had_errors: false,
            },
            false,
        );
        drop(guard);

        // Next OL poll sees `!unload_in_flight` and emits `ResumeUnloaded(["g1"])`.
        let acts_resume = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL CHRG", 92)),
            t0 + Duration::from_secs(20),
            21_000,
        );
        assert_eq!(
            acts_resume,
            vec![UpsAction::ResumeUnloaded {
                groups: vec!["g1".to_owned()],
                services: vec![],
            }]
        );
        let snap = mgr.snapshot();
        assert_eq!(snap["unloaded_for_outage"], false);
        assert_eq!(snap["unloaded_groups"], serde_json::json!([]));
        assert_eq!(snap["unload_in_flight"], false);

        // 2. `stay_idle`: mains returns while unload is in flight -> when unload finishes later,
        //    stopped groups must NOT be stranded in `unloaded_groups`.
        let cfg_idle = UpsConfig {
            enabled: true,
            debounce_seconds: 0,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            on_restore: UpsRestoreMode::StayIdle,
            restore_settle_seconds: 5,
            ..UpsConfig::default()
        };
        let mgr_idle = UpsManager::new(cfg_idle);
        let _ = mgr_idle.apply_poll(NutPollOutcome::Ok(reading_with("OB DISCHRG", 90)), t0, 1000);
        let guard_idle = mgr_idle.try_begin_unload().expect("stay_idle guard");
        let _ = mgr_idle.apply_poll(
            NutPollOutcome::Ok(reading_with("OL CHRG", 90)),
            t0 + Duration::from_secs(4),
            5000,
        );
        mgr_idle.finish_unload(
            quiet_hours::UpsUnloadResult {
                stopped_groups: vec!["g1".to_owned()],
                stopped_total_groups: 1,
                stopped_services: vec![],
                had_active_workloads: true,
                had_errors: false,
            },
            false,
        );
        drop(guard_idle);
        let snap_idle = mgr_idle.snapshot();
        assert_eq!(snap_idle["unloaded_groups"], serde_json::json!([]));
        assert_eq!(snap_idle["unloaded_for_outage"], false);

        // 3. `try_requeue_for_outage` during the debounce window preserves unresumed workloads
        //    without latching `unloaded_for_outage = true`, so `UnloadAndNotify` still fires once
        //    debounce elapses on a new blackout.
        let cfg_debounce = UpsConfig {
            enabled: true,
            debounce_seconds: 10,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            on_restore: UpsRestoreMode::ResumeLast,
            restore_settle_seconds: 5,
            ..UpsConfig::default()
        };
        let mgr_deb = UpsManager::new(cfg_debounce);
        let a0 = mgr_deb.apply_poll(NutPollOutcome::Ok(reading_with("OB DISCHRG", 95)), t0, 1000);
        assert!(a0.is_empty(), "pre-debounce poll must not unload yet");
        assert!(mgr_deb.try_requeue_for_outage(&["glm53f".into()], &["comfy".into()]));
        let snap_deb = mgr_deb.snapshot();
        assert_eq!(snap_deb["unloaded_for_outage"], false);
        assert_eq!(snap_deb["unloaded_groups"], serde_json::json!(["glm53f"]));
        assert_eq!(snap_deb["unloaded_services"], serde_json::json!(["comfy"]));
        let a1 = mgr_deb.apply_poll(
            NutPollOutcome::Ok(reading_with("OB DISCHRG", 94)),
            t0 + Duration::from_secs(11),
            12000,
        );
        assert!(
            a1.iter()
                .any(|a| matches!(a, UpsAction::UnloadAndNotify { .. })),
            "UnloadAndNotify must still fire after debounce even after try_requeue_for_outage, got: {a1:?}"
        );
    }

    #[test]
    fn post_outage_ol_lb_chrg_holds_restore_until_lb_clears_and_fsd_blocks_resume() {
        let cfg = UpsConfig {
            enabled: true,
            debounce_seconds: 5,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            on_restore: UpsRestoreMode::ResumeLast,
            restore_settle_seconds: 10,
            ..UpsConfig::default()
        };
        let mgr = UpsManager::new(cfg);
        let t0 = Instant::now();

        // 1. Outage triggers unload; record unloaded group and service.
        let _ = mgr.apply_poll(NutPollOutcome::Ok(reading_with("OB DISCHRG", 60)), t0, 1000);
        let a_unload = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OB DISCHRG", 55)),
            t0 + Duration::from_secs(6),
            7000,
        );
        assert!(
            a_unload
                .iter()
                .any(|a| matches!(a, UpsAction::UnloadAndNotify { .. }))
        );
        mgr.finish_unload(
            quiet_hours::UpsUnloadResult {
                stopped_groups: vec!["ds41f".into()],
                stopped_total_groups: 1,
                stopped_services: vec!["comfy-0".into()],
                had_active_workloads: true,
                had_errors: false,
            },
            false,
        );

        // 2. Utility mains return while UPS still asserts LB (`OL LB CHRG`).
        let a_ret = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL LB CHRG", 12)),
            t0 + Duration::from_secs(20),
            21000,
        );
        assert!(a_ret.iter().any(|a| matches!(
            a,
            UpsAction::NotifyRestored {
                will_resume: true,
                ..
            }
        )));
        assert!(mgr.is_outage_blocking());

        // Even well past `restore_settle_seconds`, `OL LB CHRG` must NOT drain or emit ResumeUnloaded.
        let a_still_lb = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL LB CHRG", 18)),
            t0 + Duration::from_secs(60),
            61000,
        );
        assert!(
            !a_still_lb
                .iter()
                .any(|a| matches!(a, UpsAction::ResumeUnloaded { .. })),
            "OL LB CHRG must not drain unloaded workloads while LB is still asserted: {a_still_lb:?}"
        );
        assert_eq!(
            mgr.snapshot()["unloaded_groups"],
            serde_json::json!(["ds41f"])
        );

        // 3. Once battery charges above LB (`OL CHRG`), restore settles cleanly and emits ResumeUnloaded.
        let a_chrg1 = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL CHRG", 25)),
            t0 + Duration::from_secs(65),
            66000,
        );
        assert!(
            a_chrg1.is_empty(),
            "must still observe settle window after LB clears"
        );
        let a_chrg2 = mgr.apply_poll(
            NutPollOutcome::Ok(reading_with("OL CHRG", 30)),
            t0 + Duration::from_secs(76),
            77000,
        );
        assert!(
            a_chrg2.iter().any(|a| matches!(
                a,
                UpsAction::ResumeUnloaded { groups, services }
                if groups == &vec!["ds41f".to_owned()] && services == &vec!["comfy-0".to_owned()]
            )),
            "expected ResumeUnloaded after OL CHRG settled, got: {a_chrg2:?}"
        );

        // 4. `OL FSD` blocks both `is_outage_blocking` and `try_requeue_for_outage` and re-arms restore.
        let mut fsd = reading_with("OL FSD", 80);
        fsd.forced_shutdown = true;
        mgr.set_reading_for_test(fsd);
        assert!(mgr.is_outage_blocking());
        assert!(mgr.try_requeue_for_outage(&["ds41f".into()], &[]));
        assert_eq!(
            mgr.snapshot()["unloaded_groups"],
            serde_json::json!(["ds41f"])
        );
    }

    fn has_unload_or_shutdown(actions: &[UpsAction]) -> bool {
        actions.iter().any(|a| {
            matches!(
                a,
                UpsAction::UnloadAndNotify { .. } | UpsAction::ShutdownAndNotify { .. }
            )
        })
    }

    #[tokio::test]
    async fn fault_matrix_never_unloads_or_shuts_down_on_stale_or_disconnected_polls() {
        let base_cfg = UpsConfig {
            enabled: true,
            debounce_seconds: 10,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            ..UpsConfig::default()
        };
        let t0 = Instant::now();

        struct StaleCase {
            label: &'static str,
            cfg: UpsConfig,
            timeline: Vec<(u64, NutPollOutcome)>,
            expected_conn: &'static str,
        }

        let cases = [
            StaleCase {
                label: "ol_then_prolonged_data_stale_past_shutdown",
                cfg: base_cfg.clone(),
                timeline: vec![
                    (0, NutPollOutcome::Ok(reading_with("OL", 100))),
                    (5, NutPollOutcome::Stale),
                    (15, NutPollOutcome::Stale),
                    (120, NutPollOutcome::Stale),
                    (360, NutPollOutcome::Stale),
                ],
                expected_conn: "stale",
            },
            StaleCase {
                label: "ol_then_prolonged_unreachable_past_shutdown",
                cfg: base_cfg.clone(),
                timeline: vec![
                    (0, NutPollOutcome::Ok(reading_with("OL", 100))),
                    (5, NutPollOutcome::Unreachable("connection refused".into())),
                    (20, NutPollOutcome::Unreachable("read timed out".into())),
                    (360, NutPollOutcome::Unreachable("eof".into())),
                ],
                expected_conn: "unreachable",
            },
            StaleCase {
                label: "brief_ob_followed_by_stale_and_unreachable_past_all_thresholds",
                cfg: base_cfg.clone(),
                timeline: vec![
                    (0, NutPollOutcome::Ok(reading_with("OB DISCHRG", 95))),
                    (5, NutPollOutcome::Stale),
                    (15, NutPollOutcome::Stale),
                    (310, NutPollOutcome::Stale),
                    (350, NutPollOutcome::Unreachable("timeout".into())),
                    (400, NutPollOutcome::Stale),
                ],
                expected_conn: "stale",
            },
            StaleCase {
                label: "cold_start_stale_and_unreachable_only",
                cfg: base_cfg.clone(),
                timeline: vec![
                    (0, NutPollOutcome::Stale),
                    (20, NutPollOutcome::Unreachable("connect refused".into())),
                    (350, NutPollOutcome::Stale),
                ],
                expected_conn: "stale",
            },
            StaleCase {
                label: "disabled_config_ignores_ob_lb_fsd",
                cfg: UpsConfig {
                    enabled: false,
                    debounce_seconds: 0,
                    shutdown_after_seconds: 1,
                    low_battery_pct: 99,
                    ..UpsConfig::default()
                },
                timeline: vec![
                    (0, NutPollOutcome::Ok(reading_with("OB LB FSD", 5))),
                    (10, NutPollOutcome::Ok(reading_with("OB LB FSD", 1))),
                ],
                expected_conn: "disabled",
            },
        ];

        for StaleCase {
            label,
            cfg,
            timeline,
            expected_conn,
        } in cases
        {
            let mut st = UpsRuntimeState::default();
            for (secs, outcome) in timeline {
                let acts = process_poll(
                    &mut st,
                    &cfg,
                    outcome,
                    t0 + Duration::from_secs(secs),
                    1_000 + secs * 1_000,
                );
                assert!(
                    !has_unload_or_shutdown(&acts),
                    "case '{label}' at t+{secs}s unexpectedly fired power action: {acts:?}"
                );
            }
            assert_eq!(st.connection_state, expected_conn, "case '{label}'");
            assert!(!st.unloaded_for_outage, "case '{label}'");
            assert!(!st.shutdown_triggered, "case '{label}'");
        }

        // End-to-end TCP protocol faults against a mock upsd server also map to Stale/Unreachable
        // and never emit power actions when fed into `process_poll`.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let responses: &[&[u8]] = &[
                b"ERR DATA-STALE\n",
                b"ERR UNKNOWN-UPS\n",
                // Truncated response: EOF right after BEGIN without any VAR lines or END.
                b"BEGIN LIST VAR cyberpower\n",
                // Immediate disconnect with zero bytes.
                b"",
            ];
            for resp in responses {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut req = String::new();
                let mut reader = BufReader::new(&mut sock);
                let _ = reader.read_line(&mut req).await;
                if !resp.is_empty() {
                    let _ = reader.get_mut().write_all(resp).await;
                }
            }
        });

        let mut st = UpsRuntimeState::default();
        let _ = process_poll(
            &mut st,
            &base_cfg,
            NutPollOutcome::Ok(reading_with("OB DISCHRG", 90)),
            t0,
            1_000,
        );
        for (idx, secs) in [15u64, 60, 320, 400].into_iter().enumerate() {
            let outcome = poll_nut_vars("127.0.0.1", port, "cyberpower").await;
            if idx == 0 {
                assert_eq!(outcome, NutPollOutcome::Stale);
            } else {
                assert!(
                    matches!(outcome, NutPollOutcome::Unreachable(_)),
                    "expected Unreachable for fault #{idx}, got {outcome:?}"
                );
            }
            let acts = process_poll(
                &mut st,
                &base_cfg,
                outcome,
                t0 + Duration::from_secs(secs),
                1_000 + secs * 1_000,
            );
            assert!(
                !has_unload_or_shutdown(&acts),
                "TCP fault #{idx} at t+{secs}s must never trigger power action: {acts:?}"
            );
        }
        server.await.unwrap();
    }

    #[test]
    fn fault_matrix_flickers_reset_debounce_and_never_accumulate_across_ol_gaps() {
        let cfg = UpsConfig {
            enabled: true,
            debounce_seconds: 10,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            on_restore: UpsRestoreMode::ResumeLast,
            restore_settle_seconds: 30,
            ..UpsConfig::default()
        };
        let t0 = Instant::now();

        // 1. Single flicker shorter than debounce (9s OB then OL) -> zero actions at all.
        let mut st = UpsRuntimeState::default();
        for (secs, status) in [
            (0, "OL"),
            (10, "OB DISCHRG"),
            (19, "OB DISCHRG"),
            (20, "OL"),
        ] {
            let acts = process_poll(
                &mut st,
                &cfg,
                NutPollOutcome::Ok(reading_with(status, 95)),
                t0 + Duration::from_secs(secs),
                1_000 + secs * 1_000,
            );
            assert!(
                acts.is_empty(),
                "brief flicker at t+{secs}s ({status}) must emit no actions: {acts:?}"
            );
        }
        assert!(st.on_battery_since.is_none());

        // 2. 40 repeated 9-second OB flickers separated by 1-second OL gaps:
        //    cumulative OB duration is 360s (> debounce_seconds AND > shutdown_after_seconds!),
        //    yet every OL resets `on_battery_since` so neither unload nor shutdown ever fires.
        let mut st_rep = UpsRuntimeState::default();
        for cycle in 0..40u64 {
            let base = cycle * 10;
            for (offset, status) in [(0, "OB DISCHRG"), (5, "OB DISCHRG"), (9, "OB DISCHRG")] {
                let secs = base + offset;
                let acts = process_poll(
                    &mut st_rep,
                    &cfg,
                    NutPollOutcome::Ok(reading_with(status, 90)),
                    t0 + Duration::from_secs(secs),
                    1_000 + secs * 1_000,
                );
                assert!(
                    acts.is_empty(),
                    "cycle {cycle} t+{secs}s must stay debounced: {acts:?}"
                );
            }
            let ol_secs = base + 9;
            // Return to OL at +9.5s (strictly below the 10s debounce threshold) before the next cycle.
            let ol_inst = t0 + Duration::from_secs(ol_secs) + Duration::from_millis(500);
            let acts = process_poll(
                &mut st_rep,
                &cfg,
                NutPollOutcome::Ok(reading_with("OL", 92)),
                ol_inst,
                1_000 + ol_secs * 1_000 + 500,
            );
            assert!(
                acts.is_empty(),
                "OL reset after un-unloaded flicker cycle {cycle} must emit no actions: {acts:?}"
            );
            assert!(
                st_rep.on_battery_since.is_none(),
                "OL must clear on_battery_since on cycle {cycle}"
            );
        }
        assert!(!st_rep.unloaded_for_outage);
        assert!(!st_rep.shutdown_triggered);

        // 3. OB flicker + DATA-STALE blip + OL recovery + fresh OB shorter than debounce:
        //    timer resets on OL so the second OB starts a brand-new debounce window.
        let mut st_mix = UpsRuntimeState::default();
        let seq = [
            (0, NutPollOutcome::Ok(reading_with("OB DISCHRG", 95))),
            (5, NutPollOutcome::Stale),
            (8, NutPollOutcome::Ok(reading_with("OL", 95))),
            (9, NutPollOutcome::Ok(reading_with("OB DISCHRG", 94))),
            (18, NutPollOutcome::Ok(reading_with("OB DISCHRG", 93))),
            (19, NutPollOutcome::Ok(reading_with("OL", 94))),
        ];
        for (secs, outcome) in seq {
            let acts = process_poll(
                &mut st_mix,
                &cfg,
                outcome,
                t0 + Duration::from_secs(secs),
                1_000 + secs * 1_000,
            );
            assert!(
                !has_unload_or_shutdown(&acts),
                "mixed flicker+stale sequence at t+{secs}s must not fire power action: {acts:?}"
            );
        }
    }

    #[test]
    fn fault_matrix_malformed_and_adversarial_nut_variables_never_trigger_power_actions() {
        let cfg = UpsConfig {
            enabled: true,
            debounce_seconds: 10,
            shutdown_after_seconds: 300,
            low_battery_pct: 20,
            ..UpsConfig::default()
        };
        let t0 = Instant::now();

        let make_vars = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        };

        struct NonOutageCase {
            label: &'static str,
            vars: BTreeMap<String, String>,
            expected_charge: Option<u8>,
            expected_status_label: Option<&'static str>,
        }

        // Matrix A: Non-OB / malformed `ups.status` payloads — must NEVER fire unload or shutdown
        // even when repeated for 400s (> debounce and > shutdown_after_seconds).
        let non_outage_cases = [
            NonOutageCase {
                label: "missing_ups_status",
                vars: make_vars(&[]),
                expected_charge: None,
                expected_status_label: Some("Unknown"),
            },
            NonOutageCase {
                label: "empty_ups_status",
                vars: make_vars(&[("ups.status", ""), ("battery.charge", "10")]),
                expected_charge: Some(10),
                expected_status_label: Some("Unknown"),
            },
            NonOutageCase {
                label: "whitespace_only_ups_status",
                vars: make_vars(&[("ups.status", "   \t  "), ("battery.charge", "5")]),
                expected_charge: Some(5),
                expected_status_label: Some("Unknown"),
            },
            NonOutageCase {
                label: "garbage_ups_status",
                vars: make_vars(&[("ups.status", "GARBAGE ??? ; rm -rf /")]),
                expected_charge: None,
                expected_status_label: None,
            },
            NonOutageCase {
                label: "calibration_and_trim_only",
                vars: make_vars(&[("ups.status", "CALIB TRIM BOOST BYPASS")]),
                expected_charge: None,
                expected_status_label: None,
            },
            NonOutageCase {
                label: "lb_alone_without_ob_or_fsd",
                vars: make_vars(&[("ups.status", "LB"), ("battery.charge", "5")]),
                expected_charge: Some(5),
                expected_status_label: None,
            },
            NonOutageCase {
                label: "ol_with_unknown_tokens",
                vars: make_vars(&[
                    ("ups.status", "OL TRIM UNKNOWN_FLAG ???"),
                    ("battery.charge", "100"),
                ]),
                expected_charge: Some(100),
                expected_status_label: None,
            },
            NonOutageCase {
                label: "ol_with_zero_charge_and_lb",
                vars: make_vars(&[("ups.status", "OL LB CHRG"), ("battery.charge", "0")]),
                expected_charge: Some(0),
                expected_status_label: None,
            },
            NonOutageCase {
                label: "ol_with_adversarial_numeric_vars",
                vars: make_vars(&[
                    ("ups.status", "OL"),
                    ("battery.charge", "NaN"),
                    ("battery.runtime", "inf"),
                    ("ups.load", "-50"),
                    ("ups.realpower.nominal", "NaN"),
                    ("input.voltage", "-inf"),
                    ("output.voltage", "not-a-voltage"),
                ]),
                expected_charge: None,
                expected_status_label: None,
            },
        ];

        for NonOutageCase {
            label,
            vars,
            expected_charge,
            expected_status_label,
        } in non_outage_cases
        {
            let reading = UpsReading::from_vars(&vars);
            assert_eq!(
                reading.battery_charge, expected_charge,
                "case '{label}' battery_charge"
            );
            if let Some(lbl) = expected_status_label {
                assert_eq!(reading.status_label, lbl, "case '{label}' status_label");
            }
            if label == "ol_with_adversarial_numeric_vars" {
                assert!(reading.battery_runtime_secs.is_none());
                assert!(reading.load_pct.is_none());
                assert!(reading.realpower_nominal_w.is_none());
                assert!(reading.estimated_load_w.is_none());
                assert!(reading.input_voltage.is_none());
                assert!(reading.output_voltage.is_none());
            }

            let mut st = UpsRuntimeState::default();
            for secs in [0u64, 5, 15, 120, 400] {
                let acts = process_poll(
                    &mut st,
                    &cfg,
                    NutPollOutcome::Ok(reading.clone()),
                    t0 + Duration::from_secs(secs),
                    1_000 + secs * 1_000,
                );
                assert!(
                    !has_unload_or_shutdown(&acts),
                    "case '{label}' at t+{secs}s must never fire power action: {acts:?}"
                );
            }
        }

        // Matrix B: Malformed / missing / out-of-range `battery.charge` on a brief `OB` pulse
        // (within `debounce_seconds`, with `low_battery_pct = 20`) MUST parse as `None` and
        // NEVER trigger a false immediate low-battery shutdown or unload.
        let bad_charge_cases: &[(&str, Option<&str>)] = &[
            ("missing_charge", None),
            ("empty_charge", Some("")),
            ("whitespace_charge", Some("   ")),
            ("alpha_charge", Some("abc")),
            ("percent_suffix_charge", Some("15%")),
            ("na_charge", Some("N/A")),
            ("nan_charge", Some("NaN")),
            ("pos_inf_charge", Some("inf")),
            ("neg_inf_charge", Some("-inf")),
            ("negative_one_charge", Some("-1")),
            ("negative_small_charge", Some("-0.1")),
            ("negative_large_charge", Some("-100")),
            ("over_100_decimal_charge", Some("100.1")),
            ("over_100_int_charge", Some("150")),
            ("huge_charge", Some("999999")),
        ];

        for &(label, charge_val) in bad_charge_cases {
            let mut vars = make_vars(&[("ups.status", "OB DISCHRG")]);
            if let Some(v) = charge_val {
                vars.insert("battery.charge".to_owned(), v.to_owned());
            }
            let reading = UpsReading::from_vars(&vars);
            assert_eq!(
                reading.battery_charge, None,
                "case '{label}' ({charge_val:?}) must reject malformed battery.charge as None"
            );

            let mut st = UpsRuntimeState::default();
            for secs in [0u64, 5, 9] {
                let acts = process_poll(
                    &mut st,
                    &cfg,
                    NutPollOutcome::Ok(reading.clone()),
                    t0 + Duration::from_secs(secs),
                    1_000 + secs * 1_000,
                );
                assert!(
                    !has_unload_or_shutdown(&acts),
                    "case '{label}' at t+{secs}s (< debounce) must never fire unload or false low-battery shutdown: {acts:?}"
                );
            }
            assert!(
                !st.shutdown_triggered,
                "case '{label}' must not latch shutdown_triggered"
            );
        }
    }

    #[tokio::test]
    async fn fault_matrix_lease_contention_and_active_workload_guards() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!(
            "chaldea-ups-fault-guards-{}-{}",
            std::process::id(),
            now_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let stop_marker = dir.join("flare-stop-invoked");
        let shutdown_marker = dir.join("shutdown-cmd-invoked");
        let fake_flare = dir.join("fake-flare");
        let local_node = crate::sys::hostname_short();
        let ls_json = serde_json::json!({
            "cluster": "sparks",
            "saved": [{
                "name": "glm53f",
                "state": "running",
                "model": "GLM",
                "url": format!("http://{local_node}:8000"),
                "nodes": [local_node],
            }],
            "nodes": [{
                "name": local_node,
                "reachable": true,
                "groups": [{"id": "g-live", "name": "glm53f", "running": true, "rank": 0}]
            }]
        });
        std::fs::write(
            &fake_flare,
            format!(
                "#!/bin/sh\nif [ \"$2\" = \"ls\" ]; then\n  cat <<'EOF'\n{ls_json}\nEOF\n  exit 0\nfi\nif [ \"$2\" = \"stop\" ]; then\n  touch '{}'\n  exit 0\nfi\nexit 0\n",
                stop_marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

        let fake_shutdown = dir.join("fake-shutdown");
        std::fs::write(
            &fake_shutdown,
            format!("#!/bin/sh\ntouch '{}'\nexit 0\n", shutdown_marker.display()),
        )
        .unwrap();
        std::fs::set_permissions(&fake_shutdown, std::fs::Permissions::from_mode(0o755)).unwrap();

        let keys = crate::keys::Keys::open(&dir).unwrap();
        let mut cfg = crate::config::Config::default();
        cfg.ups.enabled = true;
        cfg.ups.unload_on_battery = true;
        cfg.ups.debounce_seconds = 0;
        cfg.maintenance.shutdown_cmd = vec![fake_shutdown.display().to_string()];
        cfg.maintenance.nodes = vec![local_node];
        let app = Arc::new(crate::api::App::new(
            cfg,
            crate::flare::Flare::cli(fake_flare.clone(), Some("sparks".into()), Vec::new()),
            Arc::new(crate::metrics::Store::new()),
            keys,
            None,
            dir.join("state"),
        ));

        // 1. Non-preemptible `"maintenance"` lease (e.g. in-flight apt/firmware upgrade):
        //    BOTH UPS unload AND UPS emergency shutdown must refuse without preempting the lease
        //    or invoking `flare orbit stop` / `shutdown_cmd`, and both must arm retry cooldowns.
        let maint_lease = app
            .fleet_lease
            .try_acquire_non_preemptible("maintenance", "apt upgrade in progress")
            .expect("acquire non-preemptible maintenance lease");
        let inflight_guard = app.openai.acquire_inflight("glm53f");

        dispatch_and_wait(
            &app,
            UpsAction::UnloadAndNotify {
                announce: false,
                battery_charge: Some(75),
                runtime_secs: Some(600),
                load_pct: Some(40),
            },
        )
        .await;
        assert!(
            !stop_marker.exists(),
            "UPS unload must NEVER stop running groups while maintenance holds FleetLease"
        );
        assert_eq!(
            app.fleet_lease.current().map(|h| h.owner),
            Some("maintenance")
        );
        let snap_u = app.ups.snapshot();
        assert_eq!(snap_u["unloaded_for_outage"], false);
        assert!(
            snap_u["last_event"]
                .as_str()
                .unwrap_or("")
                .contains("retrying"),
            "expected unload retry event under maintenance lease: {snap_u}"
        );

        dispatch_and_wait(
            &app,
            UpsAction::ShutdownAndNotify {
                announce: false,
                reason: "low battery".to_owned(),
                battery_charge: Some(15),
                runtime_secs: Some(90),
            },
        )
        .await;
        assert!(
            !shutdown_marker.exists(),
            "UPS emergency shutdown must NEVER preempt a non-preemptible maintenance upgrade lease"
        );
        assert_eq!(
            app.fleet_lease.current().map(|h| h.owner),
            Some("maintenance")
        );
        let snap_sd = app.ups.snapshot();
        assert_eq!(snap_sd["shutdown_triggered"], false);
        assert!(
            snap_sd["shutdown_retry_in_seconds"].is_u64(),
            "failed shutdown under non-preemptible lease must arm retry cooldown: {snap_sd}"
        );

        drop(inflight_guard);
        drop(maint_lease);

        // 2. While a shutdown is actively executing (`shutdown_in_flight`), `try_begin_unload`
        //    refuses and `unload_for_ups` returns without calling `flare orbit stop`.
        let sd_guard = app
            .ups
            .try_begin_shutdown()
            .expect("acquire shutdown_in_flight");
        assert!(app.ups.is_shutdown_executing());
        assert!(app.ups.try_begin_unload().is_none());
        let res = quiet_hours::unload_for_ups(&app).await;
        assert!(!res.had_active_workloads);
        assert!(!res.had_errors);
        assert!(
            !stop_marker.exists(),
            "unload_for_ups must bail out while emergency shutdown is executing"
        );
        drop(sd_guard);

        // 3. When `unload_on_battery = false`, dispatching `UnloadAndNotify` never stops groups.
        let keys2 = crate::keys::Keys::open(&dir.join("k2")).unwrap();
        let mut cfg_no_unload = crate::config::Config::default();
        cfg_no_unload.ups.enabled = true;
        cfg_no_unload.ups.unload_on_battery = false;
        let app_no_unload = Arc::new(crate::api::App::new(
            cfg_no_unload,
            crate::flare::Flare::cli(fake_flare, Some("sparks".into()), Vec::new()),
            Arc::new(crate::metrics::Store::new()),
            keys2,
            None,
            dir.join("state2"),
        ));
        dispatch_and_wait(
            &app_no_unload,
            UpsAction::UnloadAndNotify {
                announce: false,
                battery_charge: Some(70),
                runtime_secs: Some(500),
                load_pct: Some(30),
            },
        )
        .await;
        assert!(
            !stop_marker.exists(),
            "unload_on_battery=false must never stop running groups"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
