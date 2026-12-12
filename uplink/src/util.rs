//! Shared low-level utilities used across Uplink subsystems.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

/// Current Unix timestamp in milliseconds (returns `0` only if the system clock precedes the epoch).
pub(crate) fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Resolve the operator's home directory from `$HOME`, returning `None` if unset or empty.
pub(crate) fn home_dir_opt() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Resolve the operator's home directory from `$HOME` (falling back to `.` if unset).
pub(crate) fn home_dir() -> PathBuf {
    home_dir_opt().unwrap_or_else(|| PathBuf::from("."))
}

/// Return whether the PID recorded in `path` is currently alive on Linux (empty `/proc/<pid>/cmdline`
/// treats zombies and exited processes as not alive).
pub(crate) fn pid_file_alive(path: &std::path::Path) -> bool {
    let Ok(text) = std::fs::read_to_string(path) else {
        return false;
    };
    let Ok(pid) = text.trim().parse::<u32>() else {
        return false;
    };
    if pid == 0 {
        return false;
    }
    match std::fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(cmdline) => !cmdline.is_empty(),
        Err(_) => false,
    }
}

/// POSIX-safe single-word shell quoting, leaving known-safe bare tokens unquoted for readability.
pub(crate) fn shell_quote(word: &str) -> String {
    if !word.is_empty()
        && word.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'@' | b'%' | b'_' | b'+' | b'=' | b':' | b',' | b'.' | b'/' | b'-'
                )
        })
    {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', "'\\''"))
    }
}

/// Join argv words into a POSIX shell command string safely.
pub(crate) fn shell_join(words: &[String]) -> String {
    words
        .iter()
        .map(|w| shell_quote(w))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shell_quote_handles_bare_and_metacharacters() {
        assert_eq!(shell_quote("/mnt/models/core-1"), "/mnt/models/core-1");
        assert_eq!(shell_quote("a b"), "'a b'");
        assert_eq!(shell_quote("it's"), "'it'\\''s'");
        assert_eq!(shell_quote(""), "''");
        assert_eq!(
            shell_join(&["hf".into(), "download".into(), "/mnt/my models".into()]),
            "hf download '/mnt/my models'"
        );
    }
}
