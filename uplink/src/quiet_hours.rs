//! Scheduled Quiet Hours / Off-Hours Unload & Optional Auto-Resume.
//!
//! Automatically puts the Spark cluster into a low-power, free-RAM state during user-selected
//! days and local hours (e.g. `02:00`–`08:00`) by gracefully draining and stopping running Flare
//! groups and configured auxiliary AI services (with optional OS page-cache drop). Never deletes
//! model weights, prepared FLARE cores, or saved group definitions on disk.
//!
//! At the end of the quiet window, optionally auto-resumes either the saved group(s) that were
//! running before unload (`resume_mode = "last_running"`) or a user-chosen list of saved group(s)
//! (`resume_mode = "saved_groups"`), skipping any group whose nodes are already occupied by a
//! manually started model.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::api::App;
use crate::control::{self, OperationEvent, OperationState, StopDrain};
use crate::notify;

const POLL_INTERVAL: Duration = Duration::from_secs(15);
/// Cooldown before retrying an unload deferred due to active inference or a busy cluster job.
const DEFER_RETRY_COOLDOWN: Duration = Duration::from_secs(300);
/// Maximum minutes after `end_time` during which an un-resumed window may still auto-resume
/// (prevents a stale day-old state from unexpectedly starting models after a long downtime).
const RESUME_GRACE_SECS: i64 = 60 * 60;
const MAX_RESUME_GROUPS: usize = 16;
const DEFAULT_OP_WAIT_TIMEOUT: Duration = Duration::from_secs(660);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Weekday {
    Mon,
    Tue,
    Wed,
    Thu,
    Fri,
    Sat,
    Sun,
}

impl Weekday {
    pub const ALL: [Self; 7] = [
        Self::Mon,
        Self::Tue,
        Self::Wed,
        Self::Thu,
        Self::Fri,
        Self::Sat,
        Self::Sun,
    ];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Mon => "Mon",
            Self::Tue => "Tue",
            Self::Wed => "Wed",
            Self::Thu => "Thu",
            Self::Fri => "Fri",
            Self::Sat => "Sat",
            Self::Sun => "Sun",
        }
    }

    pub const fn from_tm_wday(wday: i32) -> Self {
        match wday {
            1 => Self::Mon,
            2 => Self::Tue,
            3 => Self::Wed,
            4 => Self::Thu,
            5 => Self::Fri,
            6 => Self::Sat,
            _ => Self::Sun,
        }
    }

    pub const fn prev(self) -> Self {
        match self {
            Self::Mon => Self::Sun,
            Self::Tue => Self::Mon,
            Self::Wed => Self::Tue,
            Self::Thu => Self::Wed,
            Self::Fri => Self::Thu,
            Self::Sat => Self::Fri,
            Self::Sun => Self::Sat,
        }
    }

    pub const fn next(self) -> Self {
        match self {
            Self::Mon => Self::Tue,
            Self::Tue => Self::Wed,
            Self::Wed => Self::Thu,
            Self::Thu => Self::Fri,
            Self::Fri => Self::Sat,
            Self::Sat => Self::Sun,
            Self::Sun => Self::Mon,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeMode {
    /// Unload-only: keep models and services stopped after Quiet Hours end.
    #[default]
    None,
    /// Re-start whatever saved Flare group(s) (and optionally services) were running before unload.
    LastRunning,
    /// Start an explicit user-selected list of saved group(s) (`resume_groups`) at window end.
    SavedGroups,
}

impl ResumeMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::LastRunning => "last_running",
            Self::SavedGroups => "saved_groups",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QuietHoursConfig {
    pub enabled: bool,
    pub days: Vec<Weekday>,
    /// Local 24-hour `HH:MM` start time (e.g. `"02:00"` or `"23:00"`).
    pub start_time: String,
    /// Local 24-hour `HH:MM` end time (e.g. `"08:00"` or `"07:00"`).
    pub end_time: String,
    /// Also stop configured ComfyUI and auxiliary GPU services when unloading.
    pub stop_services: bool,
    /// Run `[uplink].pre_start` page-cache drop helper after unloading.
    pub purge_caches: bool,
    /// Graceful inference drain timeout before stopping a busy group (`5..=1800` seconds).
    pub drain_timeout_seconds: u64,
    /// Whether to force-stop a group if requests are still active after `drain_timeout_seconds`.
    pub force_after_drain: bool,
    /// What to do when the quiet window ends (`none`, `last_running`, or `saved_groups`).
    pub resume_mode: ResumeMode,
    /// Saved group names to start at `end_time` when `resume_mode == "saved_groups"`.
    pub resume_groups: Vec<String>,
    /// Also re-start services stopped during quiet hours when auto-resuming.
    pub resume_services: bool,
}

impl Default for QuietHoursConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            days: Weekday::ALL.to_vec(),
            start_time: "02:00".to_owned(),
            end_time: "08:00".to_owned(),
            stop_services: true,
            purge_caches: false,
            drain_timeout_seconds: 120,
            force_after_drain: false,
            resume_mode: ResumeMode::None,
            resume_groups: Vec::new(),
            resume_services: false,
        }
    }
}

/// Parse strict 24-hour `HH:MM` into minutes since midnight (`0..1440`).
pub fn parse_hhmm(raw: &str) -> Result<u32, String> {
    let s = raw.trim();
    let bytes = s.as_bytes();
    if bytes.len() != 5 || bytes[2] != b':' {
        return Err(format!("invalid time '{s}' (expected 24-hour HH:MM)"));
    }
    let h: u32 = s[0..2]
        .parse()
        .map_err(|_| format!("invalid hour in '{s}' (expected 00..=23)"))?;
    let m: u32 = s[3..5]
        .parse()
        .map_err(|_| format!("invalid minute in '{s}' (expected 00..=59)"))?;
    if h > 23 || m > 59 {
        return Err(format!("time '{s}' out of range (expected 00:00..=23:59)"));
    }
    Ok(h * 60 + m)
}

fn is_safe_group_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && !name.starts_with('-')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

impl QuietHoursConfig {
    /// Normalize and validate all schedule parameters.
    pub fn normalize_and_validate(mut self) -> Result<Self, String> {
        let start_min = parse_hhmm(&self.start_time)?;
        let end_min = parse_hhmm(&self.end_time)?;
        self.start_time = format!("{:02}:{:02}", start_min / 60, start_min % 60);
        self.end_time = format!("{:02}:{:02}", end_min / 60, end_min % 60);
        if start_min == end_min {
            return Err("start_time and end_time cannot be identical".to_owned());
        }
        if !(5..=1800).contains(&self.drain_timeout_seconds) {
            return Err("drain_timeout_seconds must be between 5 and 1800".to_owned());
        }

        let unique_days: BTreeSet<Weekday> = self.days.into_iter().collect();
        self.days = unique_days.into_iter().collect();
        if self.enabled && self.days.is_empty() {
            return Err("select at least one day of the week when Quiet Hours are enabled".into());
        }

        let mut dedup_groups = Vec::new();
        for raw in self.resume_groups {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if !is_safe_group_name(trimmed) {
                return Err(format!("invalid group name '{trimmed}' in resume_groups"));
            }
            if !dedup_groups.iter().any(|g: &String| g == trimmed) {
                dedup_groups.push(trimmed.to_owned());
            }
        }
        if dedup_groups.len() > MAX_RESUME_GROUPS {
            return Err(format!(
                "resume_groups cannot exceed {MAX_RESUME_GROUPS} entries"
            ));
        }
        if self.enabled && self.resume_mode == ResumeMode::SavedGroups && dedup_groups.is_empty() {
            return Err(
                "select at least one saved group when resume_mode is 'saved_groups'".to_owned(),
            );
        }
        self.resume_groups = dedup_groups;
        Ok(self)
    }
}

/// Host local wall-clock snapshot (pure value type for deterministic testing).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalClock {
    pub year: i32,
    pub month: u32,
    pub day: u32,
    pub weekday: Weekday,
    pub hour: u32,
    pub minute: u32,
    pub unix_secs: i64,
    pub utc_offset_secs: i64,
    pub tz_name: String,
}

impl LocalClock {
    pub fn minutes_since_midnight(&self) -> u32 {
        self.hour * 60 + self.minute
    }

    pub fn formatted_local(&self) -> String {
        format!(
            "{:04}-{:02}-{:02} {:02}:{:02} {}",
            self.year, self.month, self.day, self.hour, self.minute, self.tz_name
        )
    }
}

/// Read the host's current local wall clock via POSIX `localtime_r`.
pub fn local_clock_now() -> LocalClock {
    let unix_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
    let t = unix_secs as libc::time_t;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe {
        libc::localtime_r(&t, &mut tm);
    }
    let tz_name = if tm.tm_zone.is_null() {
        format_utc_offset(tm.tm_gmtoff)
    } else {
        unsafe { std::ffi::CStr::from_ptr(tm.tm_zone) }
            .to_str()
            .ok()
            .filter(|s| !s.is_empty())
            .map_or_else(|| format_utc_offset(tm.tm_gmtoff), str::to_owned)
    };
    LocalClock {
        year: tm.tm_year + 1900,
        month: (tm.tm_mon + 1).clamp(1, 12) as u32,
        day: tm.tm_mday.clamp(1, 31) as u32,
        weekday: Weekday::from_tm_wday(tm.tm_wday),
        hour: tm.tm_hour.clamp(0, 23) as u32,
        minute: tm.tm_min.clamp(0, 59) as u32,
        unix_secs,
        utc_offset_secs: tm.tm_gmtoff,
        tz_name,
    }
}

fn format_utc_offset(offset_secs: i64) -> String {
    let sign = if offset_secs >= 0 { '+' } else { '-' };
    let abs = offset_secs.unsigned_abs();
    let h = abs / 3600;
    let m = (abs % 3600) / 60;
    format!("UTC{sign}{h:02}:{m:02}")
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

fn prev_calendar_date(year: i32, month: u32, day: u32) -> (i32, u32, u32) {
    if day > 1 {
        (year, month, day - 1)
    } else if month > 1 {
        let pm = month - 1;
        (year, pm, days_in_month(year, pm))
    } else {
        (year - 1, 12, 31)
    }
}

fn next_calendar_date(year: i32, month: u32, day: u32) -> (i32, u32, u32) {
    let dim = days_in_month(year, month);
    if day < dim {
        (year, month, day + 1)
    } else if month < 12 {
        (year, month + 1, 1)
    } else {
        (year + 1, 1, 1)
    }
}

fn window_id_for(year: i32, month: u32, day: u32, start_time: &str, end_time: &str) -> String {
    format!("{year:04}-{month:02}-{day:02}@{start_time}-{end_time}")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowEval {
    pub in_window: bool,
    pub active_window_id: Option<String>,
    /// Approximate Unix seconds when the currently active window ends.
    pub active_window_end_unix_secs: Option<i64>,
    pub next_window_id: Option<String>,
    pub next_window_label: Option<String>,
}

/// Evaluate whether `now` falls inside `cfg`'s quiet window, plus the active and next window IDs.
pub fn evaluate_window(cfg: &QuietHoursConfig, now: &LocalClock) -> WindowEval {
    let (Ok(start_min), Ok(end_min)) = (parse_hhmm(&cfg.start_time), parse_hhmm(&cfg.end_time))
    else {
        return WindowEval {
            in_window: false,
            active_window_id: None,
            active_window_end_unix_secs: None,
            next_window_id: None,
            next_window_label: None,
        };
    };
    if !cfg.enabled || cfg.days.is_empty() || start_min == end_min {
        return WindowEval {
            in_window: false,
            active_window_id: None,
            active_window_end_unix_secs: None,
            next_window_id: None,
            next_window_label: None,
        };
    }

    let now_min = now.minutes_since_midnight();
    let (in_window, active_window_id, active_window_end_unix_secs) = if start_min < end_min {
        if cfg.days.contains(&now.weekday) && now_min >= start_min && now_min < end_min {
            let wid = window_id_for(now.year, now.month, now.day, &cfg.start_time, &cfg.end_time);
            let rem_mins = i64::from(end_min - now_min);
            (true, Some(wid), Some(now.unix_secs + rem_mins * 60))
        } else {
            (false, None, None)
        }
    } else {
        // Overnight window (e.g. 23:00 -> 07:00)
        if now_min >= start_min && cfg.days.contains(&now.weekday) {
            let wid = window_id_for(now.year, now.month, now.day, &cfg.start_time, &cfg.end_time);
            let rem_mins = i64::from((1440 - now_min) + end_min);
            (true, Some(wid), Some(now.unix_secs + rem_mins * 60))
        } else if now_min < end_min && cfg.days.contains(&now.weekday.prev()) {
            let (py, pm, pd) = prev_calendar_date(now.year, now.month, now.day);
            let wid = window_id_for(py, pm, pd, &cfg.start_time, &cfg.end_time);
            let rem_mins = i64::from(end_min - now_min);
            (true, Some(wid), Some(now.unix_secs + rem_mins * 60))
        } else {
            (false, None, None)
        }
    };

    // Find next upcoming window start (scanning today..today+7).
    let mut cy = now.year;
    let mut cm = now.month;
    let mut cd = now.day;
    let mut cwd = now.weekday;
    let mut next_window_id = None;
    let mut next_window_label = None;
    for offset in 0..=7u32 {
        let candidate_ok = cfg.days.contains(&cwd) && (offset > 0 || now_min < start_min);
        if candidate_ok {
            let wid = window_id_for(cy, cm, cd, &cfg.start_time, &cfg.end_time);
            let day_word = match offset {
                0 => "Today".to_owned(),
                1 => "Tomorrow".to_owned(),
                _ => cwd.label().to_owned(),
            };
            next_window_id = Some(wid);
            next_window_label = Some(format!(
                "{day_word} {}–{} ({})",
                cfg.start_time, cfg.end_time, now.tz_name
            ));
            break;
        }
        let (ny, nm, nd) = next_calendar_date(cy, cm, cd);
        cy = ny;
        cm = nm;
        cd = nd;
        cwd = cwd.next();
    }

    WindowEval {
        in_window,
        active_window_id,
        active_window_end_unix_secs,
        next_window_id,
        next_window_label,
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct QuietHoursPersisted {
    pub config: QuietHoursConfig,
    pub snoozed_window_id: Option<String>,
    pub last_unloaded_window_id: Option<String>,
    pub last_unloaded_at: Option<u64>,
    pub last_unloaded_groups: Vec<String>,
    pub last_unloaded_services: Vec<String>,
    pub last_window_end_unix_secs: Option<i64>,
    /// Accumulates saved groups/services stopped in a partial pass that later deferred on another workload.
    pub pending_window_id: Option<String>,
    pub pending_window_end_unix_secs: Option<i64>,
    pub pending_unloaded_groups: Vec<String>,
    pub pending_unloaded_services: Vec<String>,
    pub last_resumed_window_id: Option<String>,
    pub last_resumed_at: Option<u64>,
    pub last_event: Option<String>,
    pub last_error: Option<String>,
}

use crate::util::now_millis;

fn persist_file(path: &Path, state: &QuietHoursPersisted) {
    if let Err(err) = crate::config::write_atomic_json_0600(path, state)
        && tracing::dispatcher::has_been_set()
    {
        tracing::warn!(path = %path.display(), error = %err, "failed to persist quiet-hours.json");
    }
}

/// Shared runtime state and persistence manager for Scheduled Quiet Hours.
pub struct QuietHoursManager {
    state: Mutex<QuietHoursPersisted>,
    persist_path: PathBuf,
    run_lock: Arc<tokio::sync::Mutex<()>>,
    running_now: Arc<AtomicBool>,
    last_defer_at: Mutex<Option<Instant>>,
}

impl QuietHoursManager {
    pub fn open(defaults: &QuietHoursConfig, state_dir: &Path) -> Self {
        let persist_path = state_dir.join("quiet-hours.json");
        let persisted = match std::fs::read_to_string(&persist_path) {
            Ok(text) => match serde_json::from_str::<QuietHoursPersisted>(&text) {
                Ok(mut p) => match p.config.clone().normalize_and_validate() {
                    Ok(clean) => {
                        p.config = clean;
                        p
                    }
                    Err(err) => {
                        if tracing::dispatcher::has_been_set() {
                            tracing::warn!(
                                path = %persist_path.display(),
                                error = %err,
                                "persisted quiet-hours.json had invalid config; falling back to defaults"
                            );
                        }
                        QuietHoursPersisted {
                            config: defaults.clone(),
                            ..QuietHoursPersisted::default()
                        }
                    }
                },
                Err(err) => {
                    if tracing::dispatcher::has_been_set() {
                        tracing::warn!(
                            path = %persist_path.display(),
                            error = %err,
                            "could not parse quiet-hours.json; falling back to defaults"
                        );
                    }
                    QuietHoursPersisted {
                        config: defaults.clone(),
                        ..QuietHoursPersisted::default()
                    }
                }
            },
            Err(_) => QuietHoursPersisted {
                config: defaults
                    .clone()
                    .normalize_and_validate()
                    .unwrap_or_default(),
                ..QuietHoursPersisted::default()
            },
        };
        Self {
            state: Mutex::new(persisted),
            persist_path,
            run_lock: Arc::new(tokio::sync::Mutex::new(())),
            running_now: Arc::new(AtomicBool::new(false)),
            last_defer_at: Mutex::new(None),
        }
    }

    fn window_is_snoozed(snoozed_window_id: Option<&str>, window_id: Option<&str>) -> bool {
        window_id.is_some_and(|w| snoozed_window_id == Some(w))
    }

    /// True when Quiet Hours is enabled, currently inside an active window, and not snoozed.
    /// Used by on-demand hotswap so idle/off-hours unloads are not silently overridden.
    pub fn is_blocking_launches(&self) -> bool {
        let now = local_clock_now();
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !s.config.enabled {
            return false;
        }
        let eval = evaluate_window(&s.config, &now);
        eval.in_window
            && !Self::window_is_snoozed(
                s.snoozed_window_id.as_deref(),
                eval.active_window_id.as_deref(),
            )
    }

    pub fn snapshot(&self) -> Value {
        let now = local_clock_now();
        self.snapshot_at(&now)
    }

    pub fn snapshot_at(&self, now: &LocalClock) -> Value {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let eval = evaluate_window(&s.config, now);
        let target_window = eval
            .active_window_id
            .as_deref()
            .or(eval.next_window_id.as_deref());
        let snoozed = Self::window_is_snoozed(s.snoozed_window_id.as_deref(), target_window);
        json!({
            "config": s.config,
            "timezone": now.tz_name,
            "local_time": now.formatted_local(),
            "in_window": eval.in_window,
            "active_window_id": eval.active_window_id,
            "next_window_id": eval.next_window_id,
            "next_window_label": eval.next_window_label,
            "snoozed": snoozed,
            "snoozed_window_id": s.snoozed_window_id,
            "running": self.running_now.load(Ordering::Relaxed),
            "last_unloaded_window_id": s.last_unloaded_window_id,
            "last_unloaded_at": s.last_unloaded_at,
            "last_unloaded_groups": s.last_unloaded_groups,
            "last_unloaded_services": s.last_unloaded_services,
            "last_resumed_window_id": s.last_resumed_window_id,
            "last_resumed_at": s.last_resumed_at,
            "last_event": s.last_event,
            "last_error": s.last_error,
        })
    }

    pub fn update_config(&self, cfg: QuietHoursConfig) -> Result<QuietHoursConfig, String> {
        let clean = cfg.normalize_and_validate()?;
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let schedule_changed = s.config.start_time != clean.start_time
            || s.config.end_time != clean.end_time
            || s.config.days != clean.days
            || !clean.enabled;
        s.config = clean.clone();
        if schedule_changed {
            s.snoozed_window_id = None;
            s.pending_window_id = None;
            s.pending_window_end_unix_secs = None;
            s.pending_unloaded_groups.clear();
            s.pending_unloaded_services.clear();
            s.last_window_end_unix_secs = None;
        }
        persist_file(&self.persist_path, &s);
        *self.last_defer_at.lock().unwrap_or_else(|e| e.into_inner()) = None;
        Ok(clean)
    }

    /// Skip the current (if active) or next upcoming quiet window, or clear an existing snooze.
    pub fn set_snooze(&self, skip: bool) -> Result<Option<String>, String> {
        let now = local_clock_now();
        self.set_snooze_at(skip, &now)
    }

    pub fn set_snooze_at(&self, skip: bool, now: &LocalClock) -> Result<Option<String>, String> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !skip {
            s.snoozed_window_id = None;
            s.last_event = Some("snooze cleared".to_owned());
            persist_file(&self.persist_path, &s);
            return Ok(None);
        }
        if !s.config.enabled {
            return Err("Quiet Hours are disabled".to_owned());
        }
        let eval = evaluate_window(&s.config, now);
        let target = eval
            .active_window_id
            .or(eval.next_window_id)
            .ok_or_else(|| "no upcoming Quiet Hours window configured".to_owned())?;
        s.snoozed_window_id = Some(target.clone());
        s.last_event = Some(format!("snoozed window {target}"));
        persist_file(&self.persist_path, &s);
        Ok(Some(target))
    }

    fn current_state(&self) -> QuietHoursPersisted {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn mutate_and_persist(&self, f: impl FnOnce(&mut QuietHoursPersisted)) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut s);
        persist_file(&self.persist_path, &s);
    }

    fn defer_ready(&self) -> bool {
        let guard = self.last_defer_at.lock().unwrap_or_else(|e| e.into_inner());
        guard.is_none_or(|t| t.elapsed() >= DEFER_RETRY_COOLDOWN)
    }

    pub(crate) fn mark_deferred(&self, reason: &str) {
        *self.last_defer_at.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        self.mutate_and_persist(|s| {
            s.last_event = Some(format!("deferred: {reason}"));
        });
    }

    pub(crate) fn record_pending_deferral(
        &self,
        wid: String,
        window_end_unix_secs: Option<i64>,
        stopped_saved_groups: &[String],
        stopped_services: &[String],
    ) {
        self.mutate_and_persist(|s| {
            if s.pending_window_id.as_deref() != Some(wid.as_str()) {
                s.pending_window_id = Some(wid);
                s.pending_window_end_unix_secs = window_end_unix_secs;
                s.pending_unloaded_groups.clear();
                s.pending_unloaded_services.clear();
            } else if s.pending_window_end_unix_secs.is_none() {
                s.pending_window_end_unix_secs = window_end_unix_secs;
            }
            for g in stopped_saved_groups {
                if !s.pending_unloaded_groups.contains(g) {
                    s.pending_unloaded_groups.push(g.clone());
                }
            }
            for svc in stopped_services {
                if !s.pending_unloaded_services.contains(svc) {
                    s.pending_unloaded_services.push(svc.clone());
                }
            }
        });
    }

    /// When a quiet window ends while one or more unload passes were deferred, promote any
    /// accumulated `pending_*` state into `last_unloaded_*` so the normal auto-resume gate
    /// wakes partially unloaded workloads (or configured `saved_groups`) without losing them.
    pub(crate) fn promote_pending_window_if_ended(&self) -> bool {
        let mut promoted = false;
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pwid) = s.pending_window_id.take() {
            let pend_end = s.pending_window_end_unix_secs.take();
            let pend_groups = std::mem::take(&mut s.pending_unloaded_groups);
            let pend_services = std::mem::take(&mut s.pending_unloaded_services);
            if s.last_unloaded_window_id.as_deref() != Some(pwid.as_str()) {
                s.last_unloaded_window_id = Some(pwid);
                s.last_window_end_unix_secs = pend_end;
                s.last_unloaded_groups = pend_groups;
                s.last_unloaded_services = pend_services;
                if !s.last_unloaded_groups.is_empty() || !s.last_unloaded_services.is_empty() {
                    s.last_unloaded_at = Some(now_millis());
                }
                promoted = true;
            }
            persist_file(&self.persist_path, &s);
        }
        drop(s);
        if promoted {
            // Clear the unload deferral cooldown so morning auto-resume runs promptly at window end.
            *self.last_defer_at.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
        promoted
    }
}

fn cluster_busy_reason(app: &App) -> Option<&'static str> {
    if app.ups.is_outage_blocking() {
        return Some("UPS battery outage active");
    }
    if app.control.running().is_some() {
        return Some("control operation running");
    }
    if app
        .bench
        .snapshot()
        .0
        .is_some_and(|b| b.state == crate::bench::BenchmarkState::Running)
    {
        return Some("benchmark running");
    }
    if app.maint.snapshot().is_some_and(|m| m.state.is_active()) {
        return Some("fleet maintenance active");
    }
    if app.flare_update.is_active() {
        return Some("fleet Flare update active");
    }
    if app.catalog.active_download().is_some() {
        return Some("download running");
    }
    if !app.catalog.ignition.active_nodes().is_empty() {
        return Some("Ignition core build running");
    }
    // Catches synchronous leased mutations (e.g. model delete, core relocate, cores remove/gc).
    if app.fleet_lease.current().is_some() {
        return Some("storage or cluster mutation active");
    }
    None
}

async fn wait_for_operation(
    app: &Arc<App>,
    op_id: u64,
    max_wait: Duration,
) -> Option<control::Operation> {
    let mut rx = app.control.subscribe();
    if let Some(snap) = app.control.snapshot()
        && snap.id == op_id
        && snap.state != OperationState::Running
    {
        return Some(snap);
    }
    let deadline = Instant::now() + max_wait;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return app.control.snapshot().filter(|o| o.id == op_id);
        }
        match tokio::time::timeout(remaining.min(Duration::from_secs(2)), rx.recv()).await {
            Ok(Ok(OperationEvent::State(op)))
                if op.id == op_id && op.state != OperationState::Running =>
            {
                return Some(*op);
            }
            Ok(Ok(_)) => {}
            Ok(Err(_)) | Err(_) => {
                if let Some(snap) = app.control.snapshot()
                    && snap.id == op_id
                    && snap.state != OperationState::Running
                {
                    return Some(snap);
                }
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ServiceUnloadFilter {
    None,
    QuietHoursOnly,
    All,
}

struct RunningWorkloadSnapshot {
    saved_groups: Vec<String>,
    services: Vec<String>,
    has_running_groups: bool,
    any_active: bool,
}

/// Snapshot running saved Flare groups and running controllable services right before unload.
async fn snapshot_running_workloads(
    app: &Arc<App>,
    service_filter: ServiceUnloadFilter,
) -> Result<RunningWorkloadSnapshot, String> {
    let snap = crate::workload::snapshot_live(app, false).await?;
    if !snap.unmanageable_services.is_empty() {
        tracing::info!(
            services = ?snap.unmanageable_services,
            "skipping un-stoppable service(s) during unload snapshot"
        );
    }
    let saved_groups = snap.saved_group_names();
    let services = match service_filter {
        ServiceUnloadFilter::None => Vec::new(),
        ServiceUnloadFilter::QuietHoursOnly => {
            let (stop_ids, exempt_ids) = snap.quiet_hours_stoppable_service_ids();
            if !exempt_ids.is_empty() {
                tracing::info!(
                    services = ?exempt_ids,
                    "skipping quiet-hours-exempt service(s) during unload snapshot"
                );
            }
            stop_ids
        }
        ServiceUnloadFilter::All => snap.stoppable_service_ids(),
    };
    let has_running_groups = !snap.groups.is_empty();
    let any_active = has_running_groups || !services.is_empty();
    Ok(RunningWorkloadSnapshot {
        saved_groups,
        services,
        has_running_groups,
        any_active,
    })
}

/// Execute a quiet-hours unload pass while holding `run_lock` (either scheduled or manual `run-now`).
async fn execute_unload_locked(
    app: Arc<App>,
    _guard: tokio::sync::OwnedMutexGuard<()>,
    _reset: ResetBoolOnDrop,
    window_id: Option<String>,
    window_end_unix_secs: Option<i64>,
    key: &str,
) {
    if let Some(reason) = cluster_busy_reason(&app) {
        if let Some(wid) = window_id {
            app.quiet_hours
                .record_pending_deferral(wid, window_end_unix_secs, &[], &[]);
            app.quiet_hours.mark_deferred(reason);
        }
        tracing::info!(reason, "quiet hours unload deferred");
        return;
    }

    let cfg = app.quiet_hours.current_state().config;
    let service_filter = if cfg.stop_services {
        ServiceUnloadFilter::QuietHoursOnly
    } else {
        ServiceUnloadFilter::None
    };
    let RunningWorkloadSnapshot {
        saved_groups: running_saved_groups,
        services: running_services,
        has_running_groups,
        any_active,
    } = match snapshot_running_workloads(&app, service_filter).await {
        Ok(v) => v,
        Err(err) => {
            app.quiet_hours.mutate_and_persist(|s| {
                s.last_error = Some(err.clone());
                s.last_event = Some(format!("unload probe failed: {err}"));
            });
            tracing::warn!(error = %err, "quiet hours unload probe failed");
            return;
        }
    };

    // Never make an unattended scheduled stop of a running Flare group when the live metrics
    // stream is stale or offline and `force_after_drain` is disabled — active inference could be
    // missed by a blind drain check.
    if let Some(wid) = window_id.as_ref()
        && has_running_groups
        && !cfg.force_after_drain
        && !app.store.alive()
    {
        app.quiet_hours
            .record_pending_deferral(wid.clone(), window_end_unix_secs, &[], &[]);
        app.quiet_hours
            .mark_deferred("metrics stream stale or offline");
        tracing::info!(
            "quiet hours unload deferred: metrics stream stale or offline while Flare group running"
        );
        return;
    }

    if !any_active {
        // Still record the window so `resume_mode = saved_groups` can wake cleanly at `end_time`,
        // while preserving any groups/services already unloaded in an earlier deferred pass of the
        // same window!
        if let Some(wid) = window_id {
            app.quiet_hours.mutate_and_persist(|s| {
                let (prev_groups, prev_services) =
                    if s.pending_window_id.as_deref() == Some(wid.as_str()) {
                        (
                            std::mem::take(&mut s.pending_unloaded_groups),
                            std::mem::take(&mut s.pending_unloaded_services),
                        )
                    } else {
                        (Vec::new(), Vec::new())
                    };
                s.pending_window_id = None;
                s.pending_window_end_unix_secs = None;
                s.last_unloaded_window_id = Some(wid);
                s.last_unloaded_at = Some(now_millis());
                s.last_unloaded_groups = prev_groups;
                s.last_unloaded_services = prev_services;
                s.last_window_end_unix_secs = window_end_unix_secs;
                s.last_event = Some(
                    if s.last_unloaded_groups.is_empty() && s.last_unloaded_services.is_empty() {
                        "cluster already idle".to_owned()
                    } else {
                        format!(
                            "unloaded {} group(s), {} service(s)",
                            s.last_unloaded_groups.len(),
                            s.last_unloaded_services.len()
                        )
                    },
                );
                s.last_error = None;
            });
        } else {
            app.quiet_hours.mutate_and_persist(|s| {
                s.last_event = Some("run-now: cluster already idle".to_owned());
                s.last_error = None;
            });
        }
        return;
    }

    let opts = StopDrain {
        force: cfg.force_after_drain,
        drain: true,
        drain_timeout_seconds: Some(cfg.drain_timeout_seconds),
    };
    let stop_wait = Duration::from_secs(cfg.drain_timeout_seconds.saturating_add(180))
        .max(DEFAULT_OP_WAIT_TIMEOUT);

    let mut errors: Vec<String> = Vec::new();
    let mut deferred_busy = false;
    let mut stopped_services: Vec<String> = Vec::new();
    let mut stopped_saved_groups: Vec<String> = Vec::new();
    let mut stopped_total_groups: usize = 0;

    let yield_unload_to_ups =
        |wid: Option<&str>, stopped_groups: &[String], stopped_svcs: &[String]| {
            if let Some(w) = wid {
                app.quiet_hours.record_pending_deferral(
                    w.to_owned(),
                    window_end_unix_secs,
                    stopped_groups,
                    stopped_svcs,
                );
            }
            app.quiet_hours.mark_deferred("UPS battery outage active");
            tracing::info!("yielding quiet hours unload to active UPS outage");
        };

    // 1. Stop auxiliary GPU services (and legacy ComfyUI) first when `stop_services` is enabled.
    if cfg.stop_services {
        for svc_id in &running_services {
            if app.ups.is_outage_blocking() {
                yield_unload_to_ups(
                    window_id.as_deref(),
                    &stopped_saved_groups,
                    &stopped_services,
                );
                return;
            }
            let res = if svc_id == "comfy" && app.config.comfy.is_some() {
                control::comfy_stop(&app, key, cfg.force_after_drain).await
            } else {
                control::service_stop(&app, svc_id, key, cfg.force_after_drain).await
            };
            match res {
                Ok(op) => {
                    if let Some(done) =
                        wait_for_operation(&app, op.id, DEFAULT_OP_WAIT_TIMEOUT).await
                    {
                        if done.state == OperationState::Succeeded {
                            stopped_services.push(svc_id.clone());
                        } else {
                            errors.push(format!(
                                "service {svc_id}: {}",
                                done.error.unwrap_or_else(|| done.state.to_string())
                            ));
                        }
                    }
                }
                Err(
                    control::Refusal::Busy(_)
                    | control::Refusal::Active { .. }
                    | control::Refusal::ComfyBusy { .. }
                    | control::Refusal::ServiceBusy { .. },
                ) => {
                    deferred_busy = true;
                }
                Err(control::Refusal::State(_) | control::Refusal::NotConfigured(_)) => {}
                Err(err) => errors.push(format!("service {svc_id}: {err:?}")),
            }
        }
    }

    // 2. Stop all running Flare groups (saved and ad-hoc) via `control::stop` with graceful drain.
    let saved_set: BTreeSet<&str> = running_saved_groups.iter().map(String::as_str).collect();
    let ls = app.ls().await.ok();
    let mut to_stop: Vec<String> = ls
        .map(|l| {
            l.nodes
                .iter()
                .flat_map(|n| &n.groups)
                .filter(|g| g.running)
                .map(|g| g.name.clone())
                .collect()
        })
        .unwrap_or_else(|| running_saved_groups.clone());
    to_stop.sort();
    to_stop.dedup();
    for g in to_stop {
        if app.ups.is_outage_blocking() {
            yield_unload_to_ups(
                window_id.as_deref(),
                &stopped_saved_groups,
                &stopped_services,
            );
            return;
        }
        match control::stop(&app, &g, key, opts).await {
            Ok(op) => {
                if let Some(done) = wait_for_operation(&app, op.id, stop_wait).await {
                    if done.state == OperationState::Succeeded {
                        stopped_total_groups += 1;
                        if saved_set.contains(g.as_str()) {
                            stopped_saved_groups.push(g);
                        }
                    } else {
                        let msg = done.error.unwrap_or_else(|| done.state.to_string());
                        if msg.contains("timed out")
                            || msg.contains("still has")
                            || msg.contains("active")
                        {
                            deferred_busy = true;
                        } else {
                            errors.push(format!("stop {g}: {msg}"));
                        }
                    }
                }
            }
            Err(control::Refusal::Active { .. } | control::Refusal::Busy(_)) => {
                deferred_busy = true;
            }
            Err(control::Refusal::State(_)) => {}
            Err(err) => errors.push(format!("stop {g}: {err:?}")),
        }
    }

    // Post-loop UPS fence: if an outage cancelled the final group drain or arrived just as
    // `to_stop` finished, save any already-stopped workloads and yield `run_lock` before
    // `purge_cluster` or committing `last_unloaded_window_id`.
    if app.ups.is_outage_blocking() {
        yield_unload_to_ups(
            window_id.as_deref(),
            &stopped_saved_groups,
            &stopped_services,
        );
        return;
    }

    if deferred_busy && errors.is_empty() {
        if let Some(wid) = window_id {
            app.quiet_hours.record_pending_deferral(
                wid,
                window_end_unix_secs,
                &stopped_saved_groups,
                &stopped_services,
            );
            app.quiet_hours
                .mark_deferred("active inference in progress");
        } else {
            app.quiet_hours.mutate_and_persist(|s| {
                s.last_event = Some("run-now deferred: active inference in progress".to_owned());
            });
        }
        tracing::info!("quiet hours unload deferred due to active inference");
        return;
    }

    // 3. Optional OS page-cache drop (`pre_start`) once workloads are stopped.
    if cfg.purge_caches && !app.config.pre_start.is_empty() && errors.is_empty() {
        match control::purge_cluster(&app, key).await {
            Ok(op) => {
                if let Some(done) = wait_for_operation(&app, op.id, DEFAULT_OP_WAIT_TIMEOUT).await
                    && done.state != OperationState::Succeeded
                {
                    errors.push(format!(
                        "purge_caches: {}",
                        done.error.unwrap_or_else(|| done.state.to_string())
                    ));
                }
            }
            Err(err) => errors.push(format!("purge_caches: {err:?}")),
        }
    }

    // Merge any workloads already stopped in an earlier deferred pass of the same window.
    let (final_saved_groups, final_services) = {
        let s = app.quiet_hours.current_state();
        let mut groups = if window_id.is_some() && s.pending_window_id == window_id {
            s.pending_unloaded_groups
        } else {
            Vec::new()
        };
        for g in stopped_saved_groups {
            if !groups.contains(&g) {
                groups.push(g);
            }
        }
        let mut services = if window_id.is_some() && s.pending_window_id == window_id {
            s.pending_unloaded_services
        } else {
            Vec::new()
        };
        for svc in stopped_services {
            if !services.contains(&svc) {
                services.push(svc);
            }
        }
        (groups, services)
    };
    let reported_groups_count = stopped_total_groups.max(final_saved_groups.len());

    let summary = if errors.is_empty() {
        format!(
            "unloaded {} group(s), {} service(s){}",
            reported_groups_count,
            final_services.len(),
            if cfg.purge_caches && !app.config.pre_start.is_empty() {
                " + dropped caches"
            } else {
                ""
            }
        )
    } else {
        format!("unload finished with errors: {}", errors.join("; "))
    };

    let err_opt = (!errors.is_empty()).then(|| errors.join("; "));
    app.quiet_hours.mutate_and_persist(|s| {
        if let Some(wid) = window_id.clone() {
            s.last_unloaded_window_id = Some(wid);
            s.last_window_end_unix_secs = window_end_unix_secs;
        }
        s.pending_window_id = None;
        s.pending_window_end_unix_secs = None;
        s.pending_unloaded_groups.clear();
        s.pending_unloaded_services.clear();
        s.last_unloaded_at = Some(now_millis());
        s.last_unloaded_groups = final_saved_groups.clone();
        s.last_unloaded_services = final_services.clone();
        s.last_event = Some(summary.clone());
        s.last_error = err_opt.clone();
    });

    tracing::info!(
        groups = ?final_saved_groups,
        services = ?final_services,
        purge_caches = cfg.purge_caches,
        error = err_opt.as_deref().unwrap_or(""),
        "quiet hours unload completed"
    );

    app.record_audit(
        "schedule",
        json!({
            "event": "quiet_hours_unload",
            "key": key,
            "window_id": window_id,
            "groups": final_saved_groups,
            "services": final_services,
            "purge_caches": cfg.purge_caches,
            "error": err_opt,
        }),
    )
    .await;

    if app.config.notify.on_quiet_hours {
        let title = "Chaldea: Quiet Hours unload";
        let _ = notify::send(&app.config.notify, title, "low", "crescent_moon", &summary).await;
    }
}

/// Execute automated wake / resume when a previously unloaded quiet window ends.
pub(crate) async fn execute_resume(app: Arc<App>, window_id: String) {
    let _guard = match app.quiet_hours.run_lock.clone().try_lock_owned() {
        Ok(g) => g,
        Err(_) => return,
    };
    app.quiet_hours.running_now.store(true, Ordering::Relaxed);
    let _reset = ResetBoolOnDrop(app.quiet_hours.running_now.clone());

    if let Some(reason) = cluster_busy_reason(&app) {
        app.quiet_hours.mark_deferred(reason);
        tracing::info!(reason, "quiet hours auto-resume deferred");
        return;
    }

    let snap = app.quiet_hours.current_state();
    let cfg = &snap.config;
    let target_groups: Vec<String> = match cfg.resume_mode {
        ResumeMode::None => Vec::new(),
        ResumeMode::LastRunning => snap.last_unloaded_groups.clone(),
        ResumeMode::SavedGroups => cfg.resume_groups.clone(),
    };
    let target_services: Vec<String> = if cfg.resume_services {
        snap.last_unloaded_services.clone()
    } else {
        Vec::new()
    };

    let mut started_groups = Vec::new();
    let mut skipped_groups = Vec::new();
    let mut started_services = Vec::new();
    let mut errors = Vec::new();

    for group in &target_groups {
        if app.ups.is_outage_blocking() {
            app.quiet_hours.mark_deferred("UPS battery outage active");
            tracing::info!("aborting quiet hours auto-resume: UPS battery outage active");
            return;
        }
        app.invalidate().await;
        match control::start(&app, group, "quiet-hours").await {
            Ok(op) => {
                if let Some(done) = wait_for_operation(&app, op.id, DEFAULT_OP_WAIT_TIMEOUT).await {
                    if done.state == OperationState::Succeeded {
                        started_groups.push(group.clone());
                    } else {
                        errors.push(format!(
                            "start {group}: {}",
                            done.error.unwrap_or_else(|| done.state.to_string())
                        ));
                    }
                }
            }
            // Never clobber an already-running or manually-started model holding the nodes!
            Err(
                control::Refusal::Held { .. }
                | control::Refusal::AlreadyRunning(_)
                | control::Refusal::State(_),
            ) => {
                skipped_groups.push(group.clone());
            }
            Err(control::Refusal::Unknown(_)) => {
                errors.push(format!("saved group '{group}' no longer exists"));
            }
            Err(err) => errors.push(format!("start {group}: {err:?}")),
        }
    }

    for svc_id in &target_services {
        if app.ups.is_outage_blocking() {
            app.quiet_hours.mark_deferred("UPS battery outage active");
            tracing::info!("aborting quiet hours service auto-resume: UPS battery outage active");
            return;
        }
        let res = if svc_id == "comfy" && app.config.comfy.is_some() {
            control::comfy_start(&app, "quiet-hours").await
        } else {
            control::service_start(&app, svc_id, "quiet-hours").await
        };
        match res {
            Ok(op) => {
                if let Some(done) = wait_for_operation(&app, op.id, DEFAULT_OP_WAIT_TIMEOUT).await {
                    if done.state == OperationState::Succeeded {
                        started_services.push(svc_id.clone());
                    } else {
                        errors.push(format!(
                            "start service {svc_id}: {}",
                            done.error.unwrap_or_else(|| done.state.to_string())
                        ));
                    }
                }
            }
            Err(control::Refusal::State(_)) => {}
            Err(err) => errors.push(format!("start service {svc_id}: {err:?}")),
        }
    }

    // Post-loop UPS fence: never mark `window_id` as resumed if an outage aborted the last
    // group or service start.
    if app.ups.is_outage_blocking() {
        app.quiet_hours.mark_deferred("UPS battery outage active");
        tracing::info!("deferring quiet hours resume completion: UPS battery outage active");
        return;
    }

    let summary = if errors.is_empty() {
        format!(
            "resumed {} group(s), {} service(s){}",
            started_groups.len(),
            started_services.len(),
            if skipped_groups.is_empty() {
                String::new()
            } else {
                format!(" (skipped occupied: {})", skipped_groups.join(", "))
            }
        )
    } else {
        format!("resume finished with errors: {}", errors.join("; "))
    };
    let err_opt = (!errors.is_empty()).then(|| errors.join("; "));

    app.quiet_hours.mutate_and_persist(|s| {
        s.last_resumed_window_id = Some(window_id.clone());
        s.last_resumed_at = Some(now_millis());
        s.last_event = Some(summary.clone());
        s.last_error = err_opt.clone();
    });

    tracing::info!(
        window_id = %window_id,
        started_groups = ?started_groups,
        skipped_groups = ?skipped_groups,
        started_services = ?started_services,
        error = err_opt.as_deref().unwrap_or(""),
        "quiet hours auto-resume completed"
    );

    app.record_audit(
        "schedule",
        json!({
            "event": "quiet_hours_resume",
            "key": "quiet-hours",
            "window_id": window_id,
            "started_groups": started_groups,
            "skipped_groups": skipped_groups,
            "started_services": started_services,
            "error": err_opt,
        }),
    )
    .await;

    if app.config.notify.on_quiet_hours {
        let title = "Chaldea: Quiet Hours wake";
        let _ = notify::send(&app.config.notify, title, "low", "sunrise", &summary).await;
    }
}

struct ResetBoolOnDrop(Arc<AtomicBool>);
impl Drop for ResetBoolOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

pub(crate) struct UpsUnloadResult {
    /// Saved groups stopped during this pass (eligible for `resume_last` on mains restore).
    pub stopped_groups: Vec<String>,
    /// Total groups stopped (saved + unsaved ephemeral launches) for accurate operator reporting.
    pub stopped_total_groups: usize,
    pub stopped_services: Vec<String>,
    pub had_active_workloads: bool,
    pub had_errors: bool,
}

/// Dedicated short wait budget per stop operation during a UPS battery outage so a wedged
/// stop command cannot pin `run_lock` for 660 s.
const UPS_OP_WAIT_TIMEOUT: Duration = Duration::from_secs(45);

/// Immediately unload all running Flare groups & controllable auxiliary services during a UPS
/// power outage (runtime stop ONLY — never deletes weights, FLARE cores, or saved groups).
/// Uses a short 10s drain with `force: true` so battery draw drops rapidly even if a request
/// was mid-flight. Distinguishes idle-cluster success from probe/stop failures.
pub(crate) async fn unload_for_ups(app: &Arc<App>) -> UpsUnloadResult {
    if app.ups.is_shutdown_executing() {
        return UpsUnloadResult {
            stopped_groups: Vec::new(),
            stopped_total_groups: 0,
            stopped_services: Vec::new(),
            had_active_workloads: false,
            had_errors: false,
        };
    }
    // Serialize UPS unloads against Quiet Hours on the shared `run_lock` without setting
    // `quiet_hours.running_now`, so UPS outages never race Quiet Hours or pollute its UI badge.
    let Ok(_guard) = tokio::time::timeout(
        Duration::from_secs(5),
        app.quiet_hours.run_lock.clone().lock_owned(),
    )
    .await
    else {
        tracing::warn!("UPS outage unload timed out waiting for shared unload run_lock");
        return UpsUnloadResult {
            stopped_groups: Vec::new(),
            stopped_total_groups: 0,
            stopped_services: Vec::new(),
            had_active_workloads: false,
            had_errors: !app.ups.is_shutdown_executing(),
        };
    };

    let RunningWorkloadSnapshot {
        saved_groups: running_saved_groups,
        services: running_services,
        any_active,
        ..
    } = match snapshot_running_workloads(app, ServiceUnloadFilter::All).await {
        Ok(v) => v,
        Err(err) => {
            tracing::warn!(error = %err, "UPS outage unload probe failed");
            return UpsUnloadResult {
                stopped_groups: Vec::new(),
                stopped_total_groups: 0,
                stopped_services: Vec::new(),
                had_active_workloads: false,
                had_errors: !app.ups.is_shutdown_executing(),
            };
        }
    };
    if !any_active || app.ups.is_shutdown_executing() {
        return UpsUnloadResult {
            stopped_groups: Vec::new(),
            stopped_total_groups: 0,
            stopped_services: Vec::new(),
            had_active_workloads: false,
            had_errors: false,
        };
    }

    // If an in-flight control operation was just cancelled for the UPS outage, give it up to 5 s
    // to unwind before invoking `stop_for_ups` so the unload does not collide with it.
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    while app.control.running().is_some()
        && !app.ups.is_shutdown_executing()
        && Instant::now() < wait_deadline
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut had_errors = false;
    let mut stopped_services = Vec::new();
    for svc_id in &running_services {
        if app.ups.is_shutdown_executing() {
            break;
        }
        let res = if svc_id == "comfy" && app.config.comfy.is_some() {
            control::comfy_stop_for_ups(app).await
        } else {
            control::service_stop_for_ups(app, svc_id).await
        };
        match res {
            Ok(op) => {
                if let Some(done) = wait_for_operation(app, op.id, UPS_OP_WAIT_TIMEOUT).await
                    && done.state == OperationState::Succeeded
                {
                    stopped_services.push(svc_id.clone());
                } else if !app.ups.is_shutdown_executing() {
                    had_errors = true;
                }
            }
            Err(control::Refusal::FleetBusy { owner, reason }) => {
                // Yield to an active non-shutdown maintenance lease (e.g. OS upgrade) without
                // preempting it, but mark incomplete so the unload retries once released.
                if !app.ups.is_shutdown_executing() {
                    tracing::warn!(service = %svc_id, owner = %owner, reason = %reason, "UPS service stop deferred while fleet lease is held");
                    had_errors = true;
                }
            }
            Err(control::Refusal::State(_) | control::Refusal::NotConfigured(_)) => {}
            Err(err) => {
                if !app.ups.is_shutdown_executing() {
                    tracing::warn!(service = %svc_id, error = ?err, "UPS service stop failed");
                    had_errors = true;
                }
            }
        }
    }

    if app.ups.is_shutdown_executing() {
        return UpsUnloadResult {
            stopped_groups: Vec::new(),
            stopped_total_groups: 0,
            stopped_services,
            had_active_workloads: true,
            had_errors: false,
        };
    }

    let saved_set: BTreeSet<&str> = running_saved_groups.iter().map(String::as_str).collect();
    let ls = match app.ls().await {
        Ok(l) => Some(l),
        Err(err) => {
            tracing::warn!(error = %err.0, "UPS outage group re-probe failed");
            had_errors = true;
            None
        }
    };
    let mut to_stop: Vec<String> = ls
        .map(|l| {
            l.nodes
                .iter()
                .flat_map(|n| &n.groups)
                .filter(|g| g.running)
                .map(|g| g.name.clone())
                .collect()
        })
        .unwrap_or_else(|| running_saved_groups.clone());
    to_stop.sort();
    to_stop.dedup();

    let opts = StopDrain {
        force: true,
        drain: true,
        drain_timeout_seconds: Some(10),
    };
    let mut stopped_saved = Vec::new();
    let mut stopped_total_groups: usize = 0;
    for g in to_stop {
        if app.ups.is_shutdown_executing() {
            break;
        }
        match control::stop_for_ups(app, &g, opts).await {
            Ok(op) => {
                if let Some(done) = wait_for_operation(app, op.id, UPS_OP_WAIT_TIMEOUT).await
                    && done.state == OperationState::Succeeded
                {
                    stopped_total_groups += 1;
                    if saved_set.contains(g.as_str()) {
                        stopped_saved.push(g);
                    }
                } else if !app.ups.is_shutdown_executing() {
                    had_errors = true;
                }
            }
            Err(control::Refusal::State(msg)) if msg.contains("is not running") => {}
            Err(control::Refusal::FleetBusy { owner, reason }) => {
                if !app.ups.is_shutdown_executing() {
                    tracing::warn!(group = %g, owner = %owner, reason = %reason, "UPS group stop deferred while fleet lease is held");
                    had_errors = true;
                }
            }
            Err(err) => {
                if !app.ups.is_shutdown_executing() {
                    tracing::warn!(group = %g, error = ?err, "UPS group stop failed");
                    had_errors = true;
                }
            }
        }
    }
    UpsUnloadResult {
        stopped_groups: stopped_saved,
        stopped_total_groups,
        stopped_services,
        had_active_workloads: true,
        had_errors: had_errors && !app.ups.is_shutdown_executing(),
    }
}

fn defer_ups_restore_to_quiet_hours(
    app: &Arc<App>,
    groups: &[String],
    services: &[String],
) -> String {
    let now = local_clock_now();
    app.quiet_hours.mutate_and_persist(|s| {
        let eval = evaluate_window(&s.config, &now);
        if eval.in_window
            && let Some(wid) = eval.active_window_id
        {
            if s.last_unloaded_window_id.as_deref() == Some(wid.as_str()) {
                for g in groups {
                    if !s.last_unloaded_groups.contains(g) {
                        s.last_unloaded_groups.push(g.clone());
                    }
                }
                for svc in services {
                    if !s.last_unloaded_services.contains(svc) {
                        s.last_unloaded_services.push(svc.clone());
                    }
                }
            } else {
                if s.pending_window_id.as_deref() != Some(wid.as_str()) {
                    s.pending_window_id = Some(wid);
                    s.pending_window_end_unix_secs = eval.active_window_end_unix_secs;
                    s.pending_unloaded_groups.clear();
                    s.pending_unloaded_services.clear();
                } else if s.pending_window_end_unix_secs.is_none() {
                    s.pending_window_end_unix_secs = eval.active_window_end_unix_secs;
                }
                for g in groups {
                    if !s.pending_unloaded_groups.contains(g) {
                        s.pending_unloaded_groups.push(g.clone());
                    }
                }
                for svc in services {
                    if !s.pending_unloaded_services.contains(svc) {
                        s.pending_unloaded_services.push(svc.clone());
                    }
                }
            }
        }
        s.last_event = Some(format!(
            "deferred UPS restore ({} group(s), {} service(s)) until Quiet Hours end",
            groups.len(),
            services.len()
        ));
    });
    format!(
        "deferred {} group(s), {} service(s) to active Quiet Hours window",
        groups.len(),
        services.len()
    )
}

fn service_is_quiet_hours_managed(app: &App, svc_id: &str) -> bool {
    if !app.quiet_hours.current_state().config.stop_services {
        return false;
    }
    app.services
        .get(svc_id)
        .is_none_or(|svc| svc.config.stop_on_quiet_hours)
}

fn partition_quiet_hours_services(app: &App, services: &[String]) -> (Vec<String>, Vec<String>) {
    let mut managed = Vec::new();
    let mut exempt = Vec::new();
    for id in services {
        if service_is_quiet_hours_managed(app, id) {
            managed.push(id.clone());
        } else {
            exempt.push(id.clone());
        }
    }
    (managed, exempt)
}

async fn resume_service_list_for_ups(
    app: &Arc<App>,
    services: &[String],
    honor_quiet_hours_block: bool,
    started_services: &mut Vec<String>,
) -> Result<Option<String>, String> {
    for (s_idx, svc_id) in services.iter().enumerate() {
        if app.ups.try_requeue_for_outage(&[], &services[s_idx..]) {
            return Err(format!(
                "aborted UPS service restore (new outage active); re-queued {} service(s)",
                services.len() - s_idx
            ));
        }
        if honor_quiet_hours_block && app.quiet_hours.is_blocking_launches() {
            let (managed, exempt) = partition_quiet_hours_services(app, &services[s_idx..]);
            let mut deferred_msg = None;
            if !managed.is_empty() {
                deferred_msg = Some(defer_ups_restore_to_quiet_hours(app, &[], &managed));
            }
            if !exempt.is_empty() {
                Box::pin(resume_service_list_for_ups(
                    app,
                    &exempt,
                    false,
                    started_services,
                ))
                .await?;
            }
            return Ok(deferred_msg);
        }
        let res = if svc_id == "comfy" && app.config.comfy.is_some() {
            control::comfy_start(app, "ups-monitor").await
        } else {
            control::service_start(app, svc_id, "ups-monitor").await
        };
        let mut svc_started = false;
        match res {
            Ok(op) => {
                if let Some(done) = wait_for_operation(app, op.id, DEFAULT_OP_WAIT_TIMEOUT).await
                    && done.state == OperationState::Succeeded
                {
                    svc_started = true;
                    started_services.push(svc_id.clone());
                }
            }
            Err(control::Refusal::State(_)) => {
                svc_started = true;
            }
            Err(_) => {}
        }
        let next_s_idx = if svc_started { s_idx + 1 } else { s_idx };
        if next_s_idx < services.len() {
            if app.ups.try_requeue_for_outage(&[], &services[next_s_idx..]) {
                return Err(format!(
                    "aborted UPS service restore (new outage active); re-queued {} service(s)",
                    services.len() - next_s_idx
                ));
            }
            if honor_quiet_hours_block && app.quiet_hours.is_blocking_launches() {
                let (managed, exempt) =
                    partition_quiet_hours_services(app, &services[next_s_idx..]);
                let mut deferred_msg = None;
                if !managed.is_empty() {
                    deferred_msg = Some(defer_ups_restore_to_quiet_hours(app, &[], &managed));
                }
                if !exempt.is_empty() {
                    Box::pin(resume_service_list_for_ups(
                        app,
                        &exempt,
                        false,
                        started_services,
                    ))
                    .await?;
                }
                return Ok(deferred_msg);
            }
        }
    }
    Ok(None)
}

async fn defer_and_resume_exempt_for_ups(
    app: &Arc<App>,
    remaining_groups: &[String],
    remaining_services: &[String],
    started_services: &mut Vec<String>,
) -> String {
    let (managed_services, exempt_services) =
        partition_quiet_hours_services(app, remaining_services);
    let deferred_msg = if !remaining_groups.is_empty() || !managed_services.is_empty() {
        Some(defer_ups_restore_to_quiet_hours(
            app,
            remaining_groups,
            &managed_services,
        ))
    } else {
        None
    };
    if !exempt_services.is_empty()
        && let Err(abort_msg) =
            resume_service_list_for_ups(app, &exempt_services, false, started_services).await
    {
        return abort_msg;
    }
    match (deferred_msg, started_services.is_empty()) {
        (Some(msg), true) => msg,
        (Some(msg), false) => format!(
            "{msg}; resumed {} quiet-exempt service(s)",
            started_services.len()
        ),
        (None, _) => format!("resumed 0 group(s), {} service(s)", started_services.len()),
    }
}

/// Optionally resume saved group(s) & auxiliary service(s) after utility mains power has
/// stabilized (`[ups].on_restore = "resume_last"`), skipping any group whose nodes are occupied.
pub(crate) async fn resume_for_ups(
    app: &Arc<App>,
    groups: &[String],
    services: &[String],
) -> String {
    let _guard = app.quiet_hours.run_lock.clone().lock_owned().await;

    if app.ups.try_requeue_for_outage(groups, services) {
        return format!(
            "aborted UPS restore (new outage active); re-queued {} group(s), {} service(s)",
            groups.len(),
            services.len()
        );
    }

    let mut started_groups = Vec::new();
    let mut skipped_groups = Vec::new();
    let mut started_services = Vec::new();
    let mut errors = Vec::new();

    // Never wake GPUs or Quiet-Hours-managed services into an active Quiet Hours window; hand
    // them over to Quiet Hours while still restoring Quiet-Hours-exempt services immediately.
    if app.quiet_hours.is_blocking_launches() {
        return defer_and_resume_exempt_for_ups(app, groups, services, &mut started_services).await;
    }

    for (idx, group) in groups.iter().enumerate() {
        if app.ups.try_requeue_for_outage(&groups[idx..], services) {
            return format!(
                "aborted UPS restore mid-resume (new outage active); re-queued {} group(s), {} service(s)",
                groups.len() - idx,
                services.len()
            );
        }
        if app.quiet_hours.is_blocking_launches() {
            return defer_and_resume_exempt_for_ups(
                app,
                &groups[idx..],
                services,
                &mut started_services,
            )
            .await;
        }
        app.invalidate().await;
        let mut group_started = false;
        match control::start(app, group, "ups-monitor").await {
            Ok(op) => {
                if let Some(done) = wait_for_operation(app, op.id, DEFAULT_OP_WAIT_TIMEOUT).await {
                    if done.state == OperationState::Succeeded {
                        group_started = true;
                        started_groups.push(group.clone());
                    } else {
                        errors.push(format!(
                            "start {group}: {}",
                            done.error.unwrap_or_else(|| done.state.to_string())
                        ));
                    }
                }
            }
            Err(
                control::Refusal::Held { .. }
                | control::Refusal::AlreadyRunning(_)
                | control::Refusal::State(_),
            ) => {
                group_started = true;
                skipped_groups.push(group.clone());
            }
            Err(err) => errors.push(format!("start {group}: {err:?}")),
        }
        let next_idx = if group_started { idx + 1 } else { idx };
        if next_idx < groups.len() || !services.is_empty() {
            if app
                .ups
                .try_requeue_for_outage(&groups[next_idx..], services)
            {
                return format!(
                    "aborted UPS restore mid-resume (new outage active); re-queued {} group(s), {} service(s)",
                    groups.len() - next_idx,
                    services.len()
                );
            }
            if app.quiet_hours.is_blocking_launches() {
                return defer_and_resume_exempt_for_ups(
                    app,
                    &groups[next_idx..],
                    services,
                    &mut started_services,
                )
                .await;
            }
        }
    }

    match resume_service_list_for_ups(app, services, true, &mut started_services).await {
        Ok(Some(deferred_msg)) => {
            if started_services.is_empty() {
                return deferred_msg;
            }
            return format!(
                "{deferred_msg}; resumed {} service(s)",
                started_services.len()
            );
        }
        Ok(None) => {}
        Err(abort_msg) => return abort_msg,
    }

    if errors.is_empty() {
        format!(
            "resumed {} group(s), {} service(s){}",
            started_groups.len(),
            started_services.len(),
            if skipped_groups.is_empty() {
                String::new()
            } else {
                format!(" (skipped occupied: {})", skipped_groups.join(", "))
            }
        )
    } else {
        format!(
            "UPS restore resume finished with errors: {}",
            errors.join("; ")
        )
    }
}

/// Trigger an immediate quiet-hours unload on demand (`POST /api/quiet-hours/run-now`).
pub fn trigger_unload_now(
    app: Arc<App>,
    key: String,
) -> Result<Value, (axum::http::StatusCode, String)> {
    let guard = app
        .quiet_hours
        .run_lock
        .clone()
        .try_lock_owned()
        .map_err(|_| {
            (
                axum::http::StatusCode::CONFLICT,
                "a quiet-hours action is already in progress".to_owned(),
            )
        })?;
    if let Some(reason) = cluster_busy_reason(&app) {
        return Err((
            axum::http::StatusCode::CONFLICT,
            format!("cannot start quiet-hours unload while {reason}"),
        ));
    }
    app.quiet_hours.running_now.store(true, Ordering::Relaxed);
    let reset = ResetBoolOnDrop(app.quiet_hours.running_now.clone());
    tokio::spawn(async move {
        execute_unload_locked(app, guard, reset, None, None, &key).await;
    });
    Ok(json!({ "accepted": true }))
}

/// Execute one scheduler tick at `now` (factored out for deterministic testing).
pub(crate) async fn supervise_tick(app: &Arc<App>, now: &LocalClock) {
    let mut snap = app.quiet_hours.current_state();
    if !snap.config.enabled {
        return;
    }
    let eval = evaluate_window(&snap.config, now);

    if eval.in_window
        && let Some(wid) = eval.active_window_id
    {
        if QuietHoursManager::window_is_snoozed(
            snap.snoozed_window_id.as_deref(),
            Some(wid.as_str()),
        ) {
            return;
        }
        if snap.last_unloaded_window_id.as_deref() == Some(wid.as_str()) {
            return;
        }
        if !app.quiet_hours.defer_ready() {
            return;
        }
        if let Ok(guard) = app.quiet_hours.run_lock.clone().try_lock_owned() {
            app.quiet_hours.running_now.store(true, Ordering::Relaxed);
            let reset = ResetBoolOnDrop(app.quiet_hours.running_now.clone());
            execute_unload_locked(
                app.clone(),
                guard,
                reset,
                Some(wid),
                eval.active_window_end_unix_secs,
                "quiet-hours",
            )
            .await;
        }
    } else if !eval.in_window {
        // Promote any partially unloaded / deferred window into `last_unloaded_*` once the window
        // ends so `resume_mode` wakes those workloads instead of leaving them orphaned in `pending_*`.
        if app.quiet_hours.promote_pending_window_if_ended() {
            snap = app.quiet_hours.current_state();
        }
        if snap.config.resume_mode != ResumeMode::None
            && let Some(wid) = snap.last_unloaded_window_id.clone()
            && snap.last_resumed_window_id.as_deref() != Some(wid.as_str())
            && snap.snoozed_window_id.as_deref() != Some(wid.as_str())
            && let Some(end_ts) = snap.last_window_end_unix_secs
            // Tolerate a 1-hour DST spring-forward/fall-back shift while still rejecting stale days-old state.
            && now.unix_secs >= end_ts - 3600
            && now.unix_secs <= end_ts + RESUME_GRACE_SECS + 3600
            && app.quiet_hours.defer_ready()
        {
            execute_resume(app.clone(), wid).await;
        }
    }
}

/// Long-lived supervised background loop driving scheduled Quiet Hours unload & wake.
pub async fn supervise(app: Arc<App>) {
    loop {
        tokio::time::sleep(POLL_INTERVAL).await;
        let now = local_clock_now();
        supervise_tick(&app, &now).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clock(
        year: i32,
        month: u32,
        day: u32,
        weekday: Weekday,
        hour: u32,
        minute: u32,
        unix_secs: i64,
    ) -> LocalClock {
        LocalClock {
            year,
            month,
            day,
            weekday,
            hour,
            minute,
            unix_secs,
            utc_offset_secs: -5 * 3600,
            tz_name: "EST".to_owned(),
        }
    }

    #[test]
    fn validates_config_and_time_bounds() {
        let ok = QuietHoursConfig {
            enabled: true,
            days: vec![Weekday::Fri, Weekday::Mon, Weekday::Mon],
            start_time: "02:00".into(),
            end_time: "08:00".into(),
            resume_mode: ResumeMode::SavedGroups,
            resume_groups: vec!["glm53f".into(), "glm53f".into(), "dsv4f".into()],
            ..QuietHoursConfig::default()
        }
        .normalize_and_validate()
        .unwrap();
        assert_eq!(ok.days, vec![Weekday::Mon, Weekday::Fri]);
        assert_eq!(ok.resume_groups, vec!["glm53f", "dsv4f"]);

        // Rejects identical start/end, bad HH:MM, empty days when enabled, empty saved_groups, bad group token.
        assert!(
            QuietHoursConfig {
                start_time: "02:00".into(),
                end_time: "02:00".into(),
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_err()
        );
        assert!(
            QuietHoursConfig {
                start_time: "25:00".into(),
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_err()
        );
        assert!(
            QuietHoursConfig {
                enabled: true,
                days: vec![],
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_err()
        );
        assert!(
            QuietHoursConfig {
                enabled: true,
                resume_mode: ResumeMode::SavedGroups,
                resume_groups: vec![],
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_err()
        );
        assert!(
            QuietHoursConfig {
                resume_groups: vec!["../evil".into()],
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_err()
        );
        // drain_timeout_seconds matches StopDrain::timeout() bounds (5..=1800).
        assert!(
            QuietHoursConfig {
                drain_timeout_seconds: 4,
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_err()
        );
        assert!(
            QuietHoursConfig {
                drain_timeout_seconds: 1801,
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_err()
        );
        assert!(
            QuietHoursConfig {
                drain_timeout_seconds: 5,
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_ok()
        );
        assert!(
            QuietHoursConfig {
                drain_timeout_seconds: 1800,
                ..QuietHoursConfig::default()
            }
            .normalize_and_validate()
            .is_ok()
        );
    }

    #[test]
    fn promotes_partially_unloaded_deferred_window_at_window_end() {
        let dir = std::env::temp_dir().join(format!("chaldea-qh-promote-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = QuietHoursConfig {
            enabled: true,
            days: vec![Weekday::Wed],
            start_time: "02:00".into(),
            end_time: "08:00".into(),
            resume_mode: ResumeMode::LastRunning,
            ..QuietHoursConfig::default()
        };
        let mgr = QuietHoursManager::open(&cfg, &dir);
        mgr.record_pending_deferral(
            "2026-12-09@02:00-08:00".to_owned(),
            Some(1_021_600),
            &["glm53f".to_owned()],
            &["comfy".to_owned()],
        );
        mgr.mark_deferred("active inference in progress");
        assert!(
            !mgr.defer_ready(),
            "deferral cooldown must be active right after mark_deferred"
        );

        assert!(mgr.promote_pending_window_if_ended());
        assert!(
            mgr.defer_ready(),
            "promotion at window end must clear unload deferral cooldown"
        );

        let st = mgr.current_state();
        assert_eq!(
            st.last_unloaded_window_id.as_deref(),
            Some("2026-12-09@02:00-08:00")
        );
        assert_eq!(st.last_window_end_unix_secs, Some(1_021_600));
        assert_eq!(st.last_unloaded_groups, vec!["glm53f"]);
        assert_eq!(st.last_unloaded_services, vec!["comfy"]);
        assert!(st.pending_window_id.is_none());
        assert!(st.pending_unloaded_groups.is_empty());
        assert!(st.pending_unloaded_services.is_empty());

        // Second promotion call is a no-op.
        assert!(!mgr.promote_pending_window_if_ended());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn evaluates_same_day_and_overnight_windows_across_month_and_leap_boundaries() {
        // Same-day window Mon-Fri 02:00-08:00
        let cfg = QuietHoursConfig {
            enabled: true,
            days: vec![
                Weekday::Mon,
                Weekday::Tue,
                Weekday::Wed,
                Weekday::Thu,
                Weekday::Fri,
            ],
            start_time: "02:00".into(),
            end_time: "08:00".into(),
            ..QuietHoursConfig::default()
        };
        let inside = evaluate_window(&cfg, &clock(2026, 12, 9, Weekday::Wed, 3, 15, 1_000_000));
        assert!(inside.in_window);
        assert_eq!(
            inside.active_window_id.as_deref(),
            Some("2026-12-09@02:00-08:00")
        );
        assert_eq!(
            inside.active_window_end_unix_secs,
            Some(1_000_000 + 285 * 60)
        );

        let after = evaluate_window(&cfg, &clock(2026, 12, 9, Weekday::Wed, 8, 0, 1_000_000));
        assert!(!after.in_window);
        assert_eq!(
            after.next_window_id.as_deref(),
            Some("2026-12-10@02:00-08:00")
        );

        // Overnight window Fri 23:00-07:00 checked on Saturday 01:30 across leap-day boundary (2024-03-01 prev is 2024-02-29!)
        let overnight = QuietHoursConfig {
            enabled: true,
            days: vec![Weekday::Thu],
            start_time: "23:00".into(),
            end_time: "07:00".into(),
            ..QuietHoursConfig::default()
        };
        let early_fri =
            evaluate_window(&overnight, &clock(2024, 3, 1, Weekday::Fri, 1, 30, 500_000));
        assert!(early_fri.in_window);
        assert_eq!(
            early_fri.active_window_id.as_deref(),
            Some("2024-02-29@23:00-07:00")
        );
        assert_eq!(
            early_fri.active_window_end_unix_secs,
            Some(500_000 + 330 * 60)
        );

        // Snooze targets active or upcoming window and persists across reopen.
        let dir = std::env::temp_dir().join(format!("chaldea-qh-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = QuietHoursManager::open(&cfg, &dir);
        let snoozed_id = mgr
            .set_snooze_at(true, &clock(2026, 12, 9, Weekday::Wed, 1, 0, 1_000_000))
            .unwrap();
        assert_eq!(snoozed_id.as_deref(), Some("2026-12-09@02:00-08:00"));
        let reopened = QuietHoursManager::open(&QuietHoursConfig::default(), &dir);
        let snap = reopened.snapshot_at(&clock(2026, 12, 9, Weekday::Wed, 3, 0, 1_000_000));
        assert_eq!(snap["snoozed"], true);
        assert_eq!(snap["snoozed_window_id"], "2026-12-09@02:00-08:00");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ups_outage_blocks_quiet_hours_and_quiet_hours_defers_ups_resume() {
        let dir = std::env::temp_dir().join(format!("chaldea-qh-ups-fence-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let now = local_clock_now();
        let now_min = (now.hour * 60 + now.minute) as i32;
        let start_min = (now_min + 1440 - 60) % 1440;
        let end_min = (now_min + 60) % 1440;

        let mut cfg = crate::config::Config {
            flare: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
            ..crate::config::Config::default()
        };
        cfg.ups.enabled = true;
        cfg.quiet_hours = QuietHoursConfig {
            enabled: true,
            days: vec![
                Weekday::Mon,
                Weekday::Tue,
                Weekday::Wed,
                Weekday::Thu,
                Weekday::Fri,
                Weekday::Sat,
                Weekday::Sun,
            ],
            start_time: format!("{:02}:{:02}", start_min / 60, start_min % 60),
            end_time: format!("{:02}:{:02}", end_min / 60, end_min % 60),
            resume_mode: ResumeMode::LastRunning,
            ..QuietHoursConfig::default()
        };

        let mut keys = crate::keys::Keys::open(&dir).unwrap();
        let _ = keys.create("ops").unwrap();
        let flare = crate::flare::Flare::cli(
            cfg.flare.clone(),
            None,
            vec![(
                "FAKE_FLARE_STATE".into(),
                dir.join("fake-state").display().to_string(),
            )],
        );
        let app = Arc::new(App::new(
            cfg,
            flare,
            Arc::new(crate::metrics::Store::new()),
            keys,
            None,
            dir.join("state"),
        ));

        // 1. Active UPS battery outage blocks Quiet Hours actions.
        app.ups.set_reading_for_test(crate::ups::UpsReading {
            raw_status: "OB DISCHRG".into(),
            status_label: "On Battery".into(),
            on_line: false,
            on_battery: true,
            low_battery: false,
            charging: false,
            discharging: true,
            forced_shutdown: false,
            battery_charge: Some(85),
            battery_runtime_secs: Some(1800),
            load_pct: Some(30),
            realpower_nominal_w: Some(1000),
            estimated_load_w: Some(300),
            input_voltage: Some(0.0),
            output_voltage: Some(120.0),
            model: Some("TestUPS".into()),
        });
        assert_eq!(cluster_busy_reason(&app), Some("UPS battery outage active"));
        let err = trigger_unload_now(app.clone(), "ops".into()).unwrap_err();
        assert_eq!(err.0, axum::http::StatusCode::CONFLICT);
        assert!(err.1.contains("UPS battery outage active"));

        // 1b. If a new UPS outage hits before `resume_for_ups` starts workloads, `resume_for_ups`
        //     must abort immediately and re-queue both groups and services on `UpsManager` instead
        //     of dropping them or starting services onto battery power.
        let abort_msg = resume_for_ups(&app, &["glm53f".into()], &["comfy".into()]).await;
        assert!(
            abort_msg.contains("re-queued"),
            "expected re-queue message on active outage, got: {abort_msg}"
        );
        let ups_snap = app.ups.snapshot();
        assert_eq!(ups_snap["unloaded_for_outage"], false);
        assert_eq!(ups_snap["unloaded_groups"], json!(["glm53f"]));
        assert_eq!(ups_snap["unloaded_services"], json!(["comfy"]));

        // 2. When mains returns during an active Quiet Hours window before Quiet Hours has run its
        //    unload pass, UPS restore hands workloads off into `pending_unloaded_*` without
        //    stamping `last_unloaded_window_id`, so the subsequent `supervise_tick` still runs
        //    `execute_unload_locked` and promotes them into `last_unloaded_*`.
        app.ups.set_reading_for_test(crate::ups::UpsReading {
            raw_status: "OL".into(),
            status_label: "On Mains".into(),
            on_line: true,
            on_battery: false,
            low_battery: false,
            charging: false,
            discharging: false,
            forced_shutdown: false,
            battery_charge: Some(100),
            battery_runtime_secs: Some(3600),
            load_pct: Some(10),
            realpower_nominal_w: Some(1000),
            estimated_load_w: Some(100),
            input_voltage: Some(120.0),
            output_voltage: Some(120.0),
            model: Some("TestUPS".into()),
        });
        assert!(app.quiet_hours.is_blocking_launches());
        let msg = resume_for_ups(&app, &["glm53f".into()], &["comfy".into()]).await;
        assert!(
            msg.contains("Quiet Hours"),
            "expected Quiet Hours deferral message, got: {msg}"
        );
        let qh_pending = app.quiet_hours.current_state();
        assert!(
            qh_pending.last_unloaded_window_id.is_none(),
            "pending deferral must not stamp last_unloaded_window_id before Quiet Hours unload runs"
        );
        assert!(
            qh_pending
                .pending_unloaded_groups
                .contains(&"glm53f".to_owned())
        );
        assert!(
            qh_pending
                .pending_unloaded_services
                .contains(&"comfy".to_owned())
        );

        // Next Quiet Hours tick runs unload (cluster is idle in fake-flare) and promotes the
        // pending UPS workloads into `last_unloaded_*` for wake at window end.
        supervise_tick(&app, &local_clock_now()).await;
        let qh_state = app.quiet_hours.current_state();
        assert!(qh_state.last_unloaded_window_id.is_some());
        assert!(qh_state.last_unloaded_groups.contains(&"glm53f".to_owned()));
        assert!(
            qh_state
                .last_unloaded_services
                .contains(&"comfy".to_owned())
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn quiet_hours_honors_stop_on_quiet_hours_opt_out_while_ups_stops_all() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!(
            "chaldea-qh-svc-optout-{}-{}",
            std::process::id(),
            now_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Bind two ephemeral TCP listeners and keep them bound into the background task (no
        // drop-and-rebind port-stealing race or startup sleep).
        let bound_l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p1 = bound_l1.local_addr().unwrap().port();
        let bound_l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p2 = bound_l2.local_addr().unwrap().port();

        let flag_stop = dir.join("svc-stop.running");
        let flag_keep = dir.join("svc-keep.running");
        std::fs::write(&flag_stop, "1").unwrap();
        std::fs::write(&flag_keep, "1").unwrap();

        let script = dir.join("ctl");
        std::fs::write(&script, "#!/bin/sh\nrm -f \"$1\"\nexit 0\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let f1 = flag_stop.clone();
        let f2 = flag_keep.clone();
        let daemon = tokio::spawn(async move {
            let mut l1 = Some(bound_l1);
            let mut l2 = Some(bound_l2);
            loop {
                if !f1.exists() {
                    drop(l1.take());
                }
                if !f2.exists() {
                    drop(l2.take());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });

        let mut cfg = crate::config::Config {
            flare: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
            ..crate::config::Config::default()
        };
        cfg.quiet_hours.stop_services = true;
        cfg.services = vec![
            crate::config::ServiceConfig {
                id: "svc-stop".into(),
                name: Some("Stoppable During QH".into()),
                kind: crate::config::ServiceKind::Tcp,
                driver: crate::config::ServiceDriver::Command,
                start: vec!["/bin/true".into()],
                stop: vec![
                    script.display().to_string(),
                    flag_stop.display().to_string(),
                ],
                url: format!("tcp://127.0.0.1:{p1}"),
                stop_on_quiet_hours: true,
                stop_timeout_seconds: 10,
                ..crate::config::ServiceConfig::default()
            },
            crate::config::ServiceConfig {
                id: "svc-keep".into(),
                name: Some("Quiet Exempt Daemon".into()),
                kind: crate::config::ServiceKind::Tcp,
                driver: crate::config::ServiceDriver::Command,
                start: vec!["/bin/true".into()],
                stop: vec![
                    script.display().to_string(),
                    flag_keep.display().to_string(),
                ],
                url: format!("tcp://127.0.0.1:{p2}"),
                stop_on_quiet_hours: false,
                stop_timeout_seconds: 10,
                ..crate::config::ServiceConfig::default()
            },
        ];

        let mut keys = crate::keys::Keys::open(&dir).unwrap();
        let _ = keys.create("ops").unwrap();
        let flare = crate::flare::Flare::cli(
            cfg.flare.clone(),
            None,
            vec![(
                "FAKE_FLARE_STATE".into(),
                dir.join("fake-state").display().to_string(),
            )],
        );
        let app = Arc::new(App::new(
            cfg,
            flare,
            Arc::new(crate::metrics::Store::new()),
            keys,
            None,
            dir.join("state"),
        ));

        // Probe both services into the service registry cache so they register as "ready".
        let empty = std::collections::HashMap::new();
        for svc in app.services.list_configs() {
            let st = crate::services::probe_once(&svc, &empty).await;
            assert_eq!(
                st.state, "ready",
                "service {} should start ready",
                svc.config.id
            );
            app.services.set_status(st);
        }

        // 1. RunningWorkloads::stoppable_service_ids includes BOTH (UPS/Down Fleet/maintenance),
        //    while quiet_hours_stoppable_service_ids filters out svc-keep.
        let cached = crate::workload::snapshot_cached(&app);
        let all_ids = cached.stoppable_service_ids();
        assert!(all_ids.contains(&"svc-stop".to_owned()));
        assert!(all_ids.contains(&"svc-keep".to_owned()));
        let (qh_stop, qh_exempt) = cached.quiet_hours_stoppable_service_ids();
        assert_eq!(qh_stop, vec!["svc-stop"]);
        assert_eq!(qh_exempt, vec!["svc-keep"]);

        // 2. Quiet Hours unload stops only svc-stop and excludes svc-keep from last_unloaded_services.
        let guard = app.quiet_hours.run_lock.clone().lock_owned().await;
        app.quiet_hours.running_now.store(true, Ordering::Relaxed);
        let reset = ResetBoolOnDrop(app.quiet_hours.running_now.clone());
        execute_unload_locked(
            app.clone(),
            guard,
            reset,
            Some("2026-12-14@02:00-08:00".into()),
            Some(2_000_000_000),
            "quiet-hours",
        )
        .await;

        assert!(
            !flag_stop.exists(),
            "svc-stop must be stopped by Quiet Hours"
        );
        assert!(
            flag_keep.exists(),
            "svc-keep must stay running during Quiet Hours"
        );
        let qh_state = app.quiet_hours.current_state();
        assert_eq!(qh_state.last_unloaded_services, vec!["svc-stop"]);

        // 3. UPS battery unload MUST still stop svc-keep despite stop_on_quiet_hours = false.
        let ups_res = unload_for_ups(&app).await;
        assert!(
            !flag_keep.exists(),
            "UPS battery unload must stop quiet-exempt service"
        );
        assert!(
            ups_res.stopped_services.contains(&"svc-keep".to_owned()),
            "UPS unload result must include svc-keep, got: {:?}",
            ups_res.stopped_services
        );

        daemon.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn legacy_comfy_override_and_ups_restore_respect_stop_on_quiet_hours() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!(
            "chaldea-qh-comfy-ups-optout-{}-{}",
            std::process::id(),
            now_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Reserve an ephemeral port and bind it once `start-keep` runs so `service_start` observes
        // a real `stopped -> ready` transition during `resume_for_ups`.
        let probe_bind = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let keep_port = probe_bind.local_addr().unwrap().port();
        drop(probe_bind);

        let started_flag = dir.join("svc-keep.started");
        let start_script = dir.join("start-keep");
        std::fs::write(
            &start_script,
            format!("#!/bin/sh\ntouch \"{}\"\nexit 0\n", started_flag.display()),
        )
        .unwrap();
        std::fs::set_permissions(&start_script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let started_watcher = started_flag.clone();
        let keep_daemon = tokio::spawn(async move {
            let mut active: Option<tokio::net::TcpListener> = None;
            loop {
                if started_watcher.exists() && active.is_none() {
                    active = tokio::net::TcpListener::bind(("127.0.0.1", keep_port))
                        .await
                        .ok();
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        });

        let now = local_clock_now();
        let now_min = (now.hour * 60 + now.minute) as i32;
        let start_min = (now_min + 1440 - 60) % 1440;
        let end_min = (now_min + 60) % 1440;

        let mut cfg = crate::config::Config {
            flare: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
            ..crate::config::Config::default()
        };
        cfg.ups.enabled = true;
        cfg.quiet_hours = QuietHoursConfig {
            enabled: true,
            days: vec![
                Weekday::Mon,
                Weekday::Tue,
                Weekday::Wed,
                Weekday::Thu,
                Weekday::Fri,
                Weekday::Sat,
                Weekday::Sun,
            ],
            start_time: format!("{:02}:{:02}", start_min / 60, start_min % 60),
            end_time: format!("{:02}:{:02}", end_min / 60, end_min % 60),
            stop_services: true,
            resume_services: false,
            resume_mode: ResumeMode::LastRunning,
            ..QuietHoursConfig::default()
        };
        // Legacy `[comfy]` with a stop command, overridden by `[[service]] id = "comfy"` setting
        // `stop_on_quiet_hours = false`.
        cfg.comfy = Some(crate::config::ComfyConfig {
            url: "http://127.0.0.1:1".into(),
            start: vec!["/bin/true".into()],
            stop: vec!["/bin/true".into()],
            ..crate::config::ComfyConfig::default()
        });
        cfg.services = vec![
            crate::config::ServiceConfig {
                id: "comfy".into(),
                name: Some("ComfyUI Override".into()),
                kind: crate::config::ServiceKind::Comfy,
                driver: crate::config::ServiceDriver::Command,
                start: vec!["/bin/true".into()],
                stop: vec!["/bin/true".into()],
                url: "http://127.0.0.1:1".into(),
                stop_on_quiet_hours: false,
                ..crate::config::ServiceConfig::default()
            },
            crate::config::ServiceConfig {
                id: "svc-stop".into(),
                name: Some("QH Managed".into()),
                kind: crate::config::ServiceKind::Tcp,
                driver: crate::config::ServiceDriver::Command,
                start: vec!["/bin/true".into()],
                stop: vec!["/bin/true".into()],
                url: "tcp://127.0.0.1:1".into(),
                stop_on_quiet_hours: true,
                ..crate::config::ServiceConfig::default()
            },
            crate::config::ServiceConfig {
                id: "svc-keep".into(),
                name: Some("QH Exempt".into()),
                kind: crate::config::ServiceKind::Tcp,
                driver: crate::config::ServiceDriver::Command,
                start: vec![start_script.display().to_string()],
                stop: vec!["/bin/true".into()],
                url: format!("tcp://127.0.0.1:{keep_port}"),
                stop_on_quiet_hours: false,
                start_timeout_seconds: 10,
                ..crate::config::ServiceConfig::default()
            },
        ];

        let mut keys = crate::keys::Keys::open(&dir).unwrap();
        let _ = keys.create("ops").unwrap();
        let flare = crate::flare::Flare::cli(
            cfg.flare.clone(),
            None,
            vec![(
                "FAKE_FLARE_STATE".into(),
                dir.join("fake-state").display().to_string(),
            )],
        );
        let store = Arc::new(crate::metrics::Store::new());
        store.set_comfy(crate::comfy::ComfyState {
            state: "ready",
            url: "http://127.0.0.1:1".into(),
            version: None,
            running: 0,
            pending: 0,
            busy: false,
            ram_total: None,
            ram_free: None,
            vram_total: None,
            vram_free: None,
            torch_vram_total: None,
            torch_vram_free: None,
            checked_at: 1,
        });
        let app = Arc::new(App::new(cfg, flare, store, keys, None, dir.join("state")));

        // 1. Legacy `[comfy]` overridden by `[[service]] id = "comfy"` honors `stop_on_quiet_hours = false`
        //    for Quiet Hours while remaining in `stoppable_service_ids()` for UPS/Down Fleet/maint.
        let cached = crate::workload::snapshot_cached(&app);
        assert!(cached.comfy_running);
        assert!(!cached.comfy_stop_on_quiet_hours);
        assert!(cached.stoppable_service_ids().contains(&"comfy".to_owned()));
        let (qh_stop, qh_exempt) = cached.quiet_hours_stoppable_service_ids();
        assert!(!qh_stop.contains(&"comfy".to_owned()));
        assert!(qh_exempt.contains(&"comfy".to_owned()));

        // 2. During an active Quiet Hours window, `resume_for_ups` defers groups + QH-managed
        //    services (`svc-stop`) to Quiet Hours while immediately restoring quiet-exempt
        //    services (`svc-keep`) without recording them in `pending_unloaded_services`.
        assert!(app.quiet_hours.is_blocking_launches());
        let msg = resume_for_ups(
            &app,
            &["glm53f".into()],
            &["svc-stop".into(), "svc-keep".into()],
        )
        .await;
        assert!(
            msg.contains("Quiet Hours"),
            "expected Quiet Hours deferral: {msg}"
        );
        assert!(
            msg.contains("resumed 1 quiet-exempt service(s)"),
            "expected quiet-exempt service restore summary: {msg}"
        );
        assert!(
            started_flag.exists(),
            "quiet-exempt service svc-keep must be restarted immediately on UPS mains restore"
        );
        let qh_state = app.quiet_hours.current_state();
        assert!(
            qh_state
                .pending_unloaded_groups
                .contains(&"glm53f".to_owned())
        );
        assert!(
            qh_state
                .pending_unloaded_services
                .contains(&"svc-stop".to_owned())
        );
        assert!(
            !qh_state
                .pending_unloaded_services
                .contains(&"svc-keep".to_owned()),
            "quiet-exempt service must never be deferred into Quiet Hours pending_unloaded_services"
        );

        keep_daemon.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fault_matrix_window_evaluation_negative_cases() {
        let same_day = QuietHoursConfig {
            enabled: true,
            days: vec![Weekday::Wed],
            start_time: "02:00".into(),
            end_time: "08:00".into(),
            ..QuietHoursConfig::default()
        };
        let overnight = QuietHoursConfig {
            enabled: true,
            days: vec![Weekday::Thu],
            start_time: "23:00".into(),
            end_time: "07:00".into(),
            ..QuietHoursConfig::default()
        };
        let year_wrap = QuietHoursConfig {
            enabled: true,
            days: vec![Weekday::Wed],
            start_time: "23:00".into(),
            end_time: "07:00".into(),
            ..QuietHoursConfig::default()
        };

        // Sanity check positive boundary minutes for midnight wrap & year rollover.
        let wrap_in = evaluate_window(
            &overnight,
            &clock(2026, 12, 10, Weekday::Thu, 23, 0, 10_000),
        );
        assert!(wrap_in.in_window);
        assert_eq!(
            wrap_in.active_window_id.as_deref(),
            Some("2026-12-10@23:00-07:00")
        );
        let wrap_last = evaluate_window(
            &overnight,
            &clock(2026, 12, 11, Weekday::Fri, 6, 59, 10_000),
        );
        assert!(wrap_last.in_window);
        assert_eq!(
            wrap_last.active_window_id.as_deref(),
            Some("2026-12-10@23:00-07:00")
        );
        let year_in = evaluate_window(&year_wrap, &clock(2026, 1, 1, Weekday::Thu, 6, 59, 10_000));
        assert!(year_in.in_window);
        assert_eq!(
            year_in.active_window_id.as_deref(),
            Some("2025-12-31@23:00-07:00")
        );

        // Negative matrix: every entry MUST return `in_window == false` and `active_window_id == None`.
        let negative_cases: Vec<(&str, QuietHoursConfig, LocalClock)> = vec![
            (
                "disabled_inside_same_day_window",
                QuietHoursConfig {
                    enabled: false,
                    ..same_day.clone()
                },
                clock(2026, 12, 9, Weekday::Wed, 3, 0, 10_000),
            ),
            (
                "same_day_minute_before_start",
                same_day.clone(),
                clock(2026, 12, 9, Weekday::Wed, 1, 59, 10_000),
            ),
            (
                "same_day_exact_end_boundary",
                same_day.clone(),
                clock(2026, 12, 9, Weekday::Wed, 8, 0, 10_000),
            ),
            (
                "same_day_minute_after_end",
                same_day.clone(),
                clock(2026, 12, 9, Weekday::Wed, 8, 1, 10_000),
            ),
            (
                "same_day_wrong_weekday",
                same_day,
                clock(2026, 12, 10, Weekday::Thu, 3, 0, 10_000),
            ),
            (
                "midnight_wrap_22_59_boundary",
                overnight.clone(),
                clock(2026, 12, 10, Weekday::Thu, 22, 59, 10_000),
            ),
            (
                "midnight_wrap_07_00_boundary",
                overnight.clone(),
                clock(2026, 12, 11, Weekday::Fri, 7, 0, 10_000),
            ),
            (
                "midnight_wrap_07_01_boundary",
                overnight.clone(),
                clock(2026, 12, 11, Weekday::Fri, 7, 1, 10_000),
            ),
            (
                "midnight_wrap_wrong_start_day_23_00",
                overnight.clone(),
                clock(2026, 12, 11, Weekday::Fri, 23, 0, 10_000),
            ),
            (
                "midnight_wrap_after_non_scheduled_prev_day",
                overnight.clone(),
                clock(2026, 12, 12, Weekday::Sat, 1, 0, 10_000),
            ),
            (
                "midnight_wrap_early_morning_of_scheduled_day_when_prev_day_excluded",
                overnight,
                clock(2026, 12, 10, Weekday::Thu, 0, 30, 10_000),
            ),
            (
                "year_rollover_07_00_boundary",
                year_wrap,
                clock(2026, 1, 1, Weekday::Thu, 7, 0, 10_000),
            ),
            (
                "empty_days_when_enabled",
                QuietHoursConfig {
                    enabled: true,
                    days: vec![],
                    start_time: "00:00".into(),
                    end_time: "23:59".into(),
                    ..QuietHoursConfig::default()
                },
                clock(2026, 12, 9, Weekday::Wed, 12, 0, 10_000),
            ),
        ];

        for (label, cfg, now) in negative_cases {
            let eval = evaluate_window(&cfg, &now);
            assert!(
                !eval.in_window && eval.active_window_id.is_none(),
                "case '{label}' must not evaluate in_window: {eval:?}"
            );
        }

        // Degenerate and malformed schedules: rejected by `normalize_and_validate()` AND never
        // evaluate `in_window == true` even if constructed directly without validation.
        let malformed_pairs = [
            ("identical_0200", "02:00", "02:00"),
            ("identical_midnight", "00:00", "00:00"),
            ("identical_2359", "23:59", "23:59"),
            ("hour_24_start", "24:00", "08:00"),
            ("hour_24_end", "02:00", "24:00"),
            ("hour_25_start", "25:00", "08:00"),
            ("min_60_start", "02:60", "08:00"),
            ("min_60_end", "02:00", "08:60"),
            ("short_hour", "2:00", "08:00"),
            ("short_minute", "02:5", "08:00"),
            ("empty_start", "", "08:00"),
            ("empty_end", "02:00", ""),
            ("non_numeric", "ab:cd", "08:00"),
            ("negative_hour", "-1:00", "08:00"),
            ("seconds_suffix", "02:00:00", "08:00"),
        ];
        let test_now = clock(2026, 12, 9, Weekday::Wed, 3, 0, 10_000);
        for (label, start, end) in malformed_pairs {
            let cfg = QuietHoursConfig {
                enabled: true,
                days: Weekday::ALL.to_vec(),
                start_time: start.to_owned(),
                end_time: end.to_owned(),
                ..QuietHoursConfig::default()
            };
            assert!(
                cfg.clone().normalize_and_validate().is_err(),
                "malformed schedule '{label}' ({start}->{end}) must fail validation"
            );
            let eval = evaluate_window(&cfg, &test_now);
            assert!(
                !eval.in_window && eval.active_window_id.is_none(),
                "malformed schedule '{label}' ({start}->{end}) must never match in_window: {eval:?}"
            );
        }
    }

    #[tokio::test]
    async fn fault_matrix_supervise_tick_never_unloads_under_guards() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!(
            "chaldea-qh-fault-matrix-{}-{}",
            std::process::id(),
            now_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let stop_marker = dir.join("flare-stop-invoked");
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

        let make_app = |sub: &str, qh_cfg: QuietHoursConfig| -> Arc<App> {
            let sub_dir = dir.join(sub);
            std::fs::create_dir_all(&sub_dir).unwrap();
            let keys = crate::keys::Keys::open(&sub_dir).unwrap();
            let mut cfg = crate::config::Config::default();
            cfg.ups.enabled = true;
            cfg.quiet_hours = qh_cfg;
            Arc::new(App::new(
                cfg,
                crate::flare::Flare::cli(fake_flare.clone(), Some("sparks".into()), Vec::new()),
                Arc::new(crate::metrics::Store::new()),
                keys,
                None,
                sub_dir.join("state"),
            ))
        };

        let ingest_live_sample = |app: &App| {
            let sample: crate::flare::Sample = serde_json::from_value(serde_json::json!({
                "cluster": "sparks",
                "nodes": [{
                    "name": "spark-0",
                    "reachable": true,
                    "memory_total": 137_438_953_472u64,
                    "memory_free": 68_719_476_736u64,
                    "groups": [{
                        "id": "g-live",
                        "name": "glm53f",
                        "running": true,
                        "rank": 0,
                        "serving": true,
                        "uptime_seconds": 120
                    }]
                }]
            }))
            .unwrap();
            app.store.ingest(&sample);
            assert!(app.store.alive());
        };

        let overnight_cfg = QuietHoursConfig {
            enabled: true,
            days: vec![Weekday::Thu],
            start_time: "23:00".into(),
            end_time: "07:00".into(),
            stop_services: false,
            drain_timeout_seconds: 5,
            force_after_drain: false,
            ..QuietHoursConfig::default()
        };
        let inside_thu_night = clock(2026, 12, 10, Weekday::Thu, 23, 15, 1_800_000_000);
        let active_wid = "2026-12-10@23:00-07:00";

        // 1. Disabled schedule never unloads even inside configured hours.
        let app_disabled = make_app(
            "disabled",
            QuietHoursConfig {
                enabled: false,
                ..overnight_cfg.clone()
            },
        );
        ingest_live_sample(&app_disabled);
        supervise_tick(&app_disabled, &inside_thu_night).await;
        assert!(
            !stop_marker.exists(),
            "disabled Quiet Hours must not unload"
        );

        // 2. Outside midnight-wrap window boundaries (`22:59`, `07:00`, `07:01`) never unload.
        let app_bounds = make_app("bounds", overnight_cfg.clone());
        ingest_live_sample(&app_bounds);
        for (label, tick_now) in [
            (
                "22:59",
                clock(2026, 12, 10, Weekday::Thu, 22, 59, 1_800_000_000),
            ),
            (
                "07:00",
                clock(2026, 12, 11, Weekday::Fri, 7, 0, 1_800_028_860),
            ),
            (
                "07:01",
                clock(2026, 12, 11, Weekday::Fri, 7, 1, 1_800_028_920),
            ),
        ] {
            supervise_tick(&app_bounds, &tick_now).await;
            assert!(
                !stop_marker.exists(),
                "outside-window boundary {label} must never unload"
            );
        }

        // 3. Already unloaded in the current window never re-fires unload.
        let app_done = make_app("already-done", overnight_cfg.clone());
        ingest_live_sample(&app_done);
        app_done.quiet_hours.mutate_and_persist(|s| {
            s.last_unloaded_window_id = Some(active_wid.to_owned());
        });
        supervise_tick(&app_done, &inside_thu_night).await;
        assert!(
            !stop_marker.exists(),
            "already-unloaded window must not re-unload"
        );

        // 4. Snoozed window never fires unload.
        let app_snoozed = make_app("snoozed", overnight_cfg.clone());
        ingest_live_sample(&app_snoozed);
        app_snoozed
            .quiet_hours
            .set_snooze_at(true, &inside_thu_night)
            .unwrap();
        supervise_tick(&app_snoozed, &inside_thu_night).await;
        assert!(!stop_marker.exists(), "snoozed window must not unload");

        // 5. Malformed/degenerate schedule (bypassing validation directly into state) never fires.
        for (label, start, end) in [
            ("equal-times", "23:00", "23:00"),
            ("bad-hhmm", "25:99", "07:00"),
        ] {
            let app_bad = make_app(label, overnight_cfg.clone());
            ingest_live_sample(&app_bad);
            app_bad.quiet_hours.mutate_and_persist(|s| {
                s.config.start_time = start.to_owned();
                s.config.end_time = end.to_owned();
            });
            supervise_tick(&app_bad, &inside_thu_night).await;
            assert!(
                !stop_marker.exists(),
                "malformed schedule '{label}' must never unload"
            );
        }

        // 6. Stale/offline metrics stream (`!app.store.alive()`) with `force_after_drain = false`
        //    defers cleanly and NEVER stops a running Flare group.
        let app_stale = make_app("stale-metrics", overnight_cfg.clone());
        assert!(!app_stale.store.alive());
        supervise_tick(&app_stale, &inside_thu_night).await;
        assert!(
            !stop_marker.exists(),
            "stale/offline metrics stream must never unload running Flare group when force_after_drain=false"
        );
        let stale_st = app_stale.quiet_hours.current_state();
        assert!(stale_st.last_unloaded_window_id.is_none());
        assert!(
            stale_st
                .last_event
                .as_deref()
                .unwrap_or("")
                .contains("metrics stream stale or offline"),
            "expected stale-metrics deferral event, got: {:?}",
            stale_st.last_event
        );

        // 7. FleetLease contention (maintenance / download / bench / control) defers cleanly.
        for (owner, reason, non_preemptible) in [
            ("maintenance", "apt upgrade", true),
            ("download", "hf download", false),
            ("bench", "astrolabe run", false),
            ("control", "manual switch", false),
        ] {
            let app_lease = make_app(&format!("lease-{owner}"), overnight_cfg.clone());
            ingest_live_sample(&app_lease);
            let _guard = if non_preemptible {
                app_lease
                    .fleet_lease
                    .try_acquire_non_preemptible(owner, reason)
                    .unwrap()
            } else {
                app_lease.fleet_lease.try_acquire(owner, reason).unwrap()
            };
            supervise_tick(&app_lease, &inside_thu_night).await;
            assert!(
                !stop_marker.exists(),
                "FleetLease held by '{owner}' must prevent scheduled Quiet Hours unload"
            );
            assert!(
                app_lease
                    .quiet_hours
                    .current_state()
                    .last_unloaded_window_id
                    .is_none()
            );
            let err = trigger_unload_now(app_lease.clone(), "ops".into()).unwrap_err();
            assert_eq!(err.0, axum::http::StatusCode::CONFLICT);
        }

        // 8. Active inference without `force_after_drain` drains to timeout and refuses unload cleanly.
        let app_busy = make_app("active-inference", overnight_cfg);
        ingest_live_sample(&app_busy);
        let _inflight = app_busy.openai.acquire_inflight("glm53f");
        supervise_tick(&app_busy, &inside_thu_night).await;
        assert!(
            !stop_marker.exists(),
            "active inference without force_after_drain must NEVER invoke flare orbit stop"
        );
        let busy_st = app_busy.quiet_hours.current_state();
        assert!(
            busy_st.last_unloaded_window_id.is_none(),
            "deferred active-inference unload must not stamp last_unloaded_window_id"
        );
        assert!(
            busy_st
                .last_event
                .as_deref()
                .unwrap_or("")
                .contains("active inference"),
            "expected active-inference deferral event, got: {:?}",
            busy_st.last_event
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
