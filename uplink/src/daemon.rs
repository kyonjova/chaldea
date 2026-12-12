//! Daemon PID-file lifecycle shared by `chaldea uplink` and `chaldea uninstall`.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::config;

pub(crate) fn pid_file(state_dir: &Path) -> PathBuf {
    state_dir.join("uplink.pid")
}

pub(crate) fn log_file(state_dir: &Path) -> PathBuf {
    state_dir.join("uplink.log")
}

/// Extract Linux `/proc/<pid>/stat` field 22 (`starttime` in clock ticks since boot),
/// handling process names (`comm`) that contain spaces or parentheses.
pub(crate) fn parse_proc_stat_starttime(stat: &str) -> Option<u64> {
    let (_, rest) = stat.rsplit_once(')')?;
    // Field 3 (`state`) is index 0 in `rest.split_whitespace()`, so field 22 is index 19.
    rest.split_whitespace().nth(19)?.parse::<u64>().ok()
}

pub(crate) fn proc_start_time(pid: i32) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    parse_proc_stat_starttime(&stat)
}

pub(crate) fn write_pid_file(state_dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    config::ensure_private_dir_0700(state_dir)?;
    let pid = std::process::id() as i32;
    let content = match proc_start_time(pid) {
        Some(start) => format!("{pid} {start}\n"),
        None => format!("{pid}\n"),
    };
    let path = pid_file(state_dir);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&path)?;
    file.write_all(content.as_bytes())?;
    let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
    Ok(())
}

pub(crate) fn parse_pid_file_contents(raw: &str) -> Option<(i32, Option<u64>)> {
    let mut parts = raw.split_whitespace();
    let pid = parts.next()?.parse::<i32>().ok()?;
    let start = parts.next().and_then(|s| s.parse::<u64>().ok());
    Some((pid, start))
}

pub(crate) fn proc_matches_chaldea_uplink(pid: i32, expected_start: Option<u64>) -> bool {
    if pid <= 0 {
        return false;
    }
    let Ok(name) = fs::read_to_string(format!("/proc/{pid}/comm")) else {
        return false;
    };
    if name.trim() != "chaldea" {
        return false;
    }
    if let Some(expected) = expected_start
        && proc_start_time(pid) != Some(expected)
    {
        return false;
    }
    // Intentionally do NOT compare `/proc/<pid>/exe` against `std::env::current_exe()` of the
    // calling CLI: operators routinely run `uplink status`/`stop` from a build-tree binary while
    // the daemon runs from `~/.local/bin/chaldea`. Checking `/proc/<pid>/comm` plus the 64-bit
    // boot-relative `starttime` defeats PID reuse. For legacy plain-PID files without a recorded
    // start time, also confirm `uplink` in cmdline so `chaldea top` or `chaldea doctor` can never
    // be signalled on PID reuse.
    if expected_start.is_none()
        && let Ok(cmdline) = fs::read(format!("/proc/{pid}/cmdline"))
    {
        let has_uplink = cmdline.split(|&b| b == 0).any(|arg| arg == b"uplink");
        if !has_uplink {
            return false;
        }
    }
    true
}

/// The process the PID file names, when it is verified to be the live `chaldea uplink` daemon.
pub(crate) fn running_pid(state_dir: &Path) -> Option<i32> {
    let raw = fs::read_to_string(pid_file(state_dir)).ok()?;
    let (pid, expected_start) = parse_pid_file_contents(&raw)?;
    proc_matches_chaldea_uplink(pid, expected_start).then_some(pid)
}

/// Send `SIGTERM` to the verified live `chaldea uplink` daemon recorded in `state_dir/uplink.pid`
/// and wait up to `wait_timeout` for it to exit. Returns `true` if a live daemon was signalled.
pub(crate) fn stop_running_daemon(state_dir: &Path, wait_timeout: Duration) -> bool {
    let raw = match fs::read_to_string(pid_file(state_dir)) {
        Ok(r) => r,
        Err(_) => return false,
    };
    let Some((pid, expected_start)) = parse_pid_file_contents(&raw) else {
        return false;
    };
    if pid == std::process::id() as i32 || !proc_matches_chaldea_uplink(pid, expected_start) {
        return false;
    }
    // SAFETY: `pid` has been verified via `/proc/<pid>/comm` + `starttime` (or cmdline) to be
    // the live `chaldea uplink` daemon and not our own PID.
    if unsafe { libc::kill(pid, libc::SIGTERM) } != 0 {
        return false;
    }
    let deadline = Instant::now() + wait_timeout;
    while Instant::now() < deadline {
        if !proc_matches_chaldea_uplink(pid, expected_start) {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_and_parse_pid_starttime_never_signals_self_or_stale_start() {
        let dir = std::env::temp_dir().join(format!("chaldea-daemon-pid-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        write_pid_file(&dir).unwrap();
        let raw = fs::read_to_string(pid_file(&dir)).unwrap();
        let (pid, start) = parse_pid_file_contents(&raw).expect("pid + starttime parses");
        assert_eq!(pid, std::process::id() as i32);
        assert!(start.is_some());
        assert!(!stop_running_daemon(&dir, Duration::from_millis(50)));
        let _ = fs::remove_dir_all(&dir);
    }
}
