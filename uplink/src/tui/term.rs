//! Raw terminal management (RAII alt-screen, cbreak input, TIOCGWINSZ, SIGWINCH, key decoding).
//!
//! Derived from `corona` (https://github.com/original-el8/corona)
//! Copyright 2026 Jason Cook
//! Licensed under the Apache License, Version 2.0 (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: added ANSI escape sequence decoding (`Up`, `Down`, `PageUp`,
//! `PageDown`, `Enter`, `Esc`) for interactive menus and log scrolling.

use std::io::{self, Write};
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, Once};

static RESIZED: AtomicBool = AtomicBool::new(false);
static SAVED_TERMIOS: Mutex<Option<libc::termios>> = Mutex::new(None);
static PANIC_HOOK_ONCE: Once = Once::new();

fn install_panic_restore_hook() {
    PANIC_HOOK_ONCE.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if let Ok(guard) = SAVED_TERMIOS.lock()
                && let Some(orig) = *guard
            {
                unsafe {
                    let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSADRAIN, &orig);
                }
                let mut out = io::stdout().lock();
                let _ = out.write_all(b"\x1b[?25h\x1b[?1049l");
                let _ = out.flush();
            }
            prev(info);
        }));
    });
}

extern "C" fn handle_sigwinch(_sig: libc::c_int) {
    RESIZED.store(true, Ordering::Relaxed);
}

pub fn take_resized() -> bool {
    RESIZED.swap(false, Ordering::Relaxed)
}

pub fn terminal_size() -> (usize, usize) {
    let mut ws = MaybeUninit::<libc::winsize>::zeroed();
    let rc = unsafe { libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, ws.as_mut_ptr()) };
    if rc == 0 {
        let ws = unsafe { ws.assume_init() };
        if ws.ws_col > 0 && ws.ws_row > 0 {
            return (ws.ws_col as usize, ws.ws_row as usize);
        }
    }
    let cols = std::env::var("COLUMNS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(140);
    let rows = std::env::var("LINES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(32);
    (cols, rows)
}

pub fn is_tty() -> bool {
    unsafe { libc::isatty(libc::STDIN_FILENO) != 0 && libc::isatty(libc::STDOUT_FILENO) != 0 }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Key {
    Char(char),
    Enter,
    Esc,
    Tab,
    Up,
    Down,
    Left,
    Right,
    PageUp,
    PageDown,
    CtrlC,
}

pub fn decode_key(bytes: &[u8]) -> Option<Key> {
    let &first = bytes.first()?;
    match first {
        0x03 => Some(Key::CtrlC),
        b'\r' | b'\n' => Some(Key::Enter),
        b'\t' => Some(Key::Tab),
        0x1b => {
            if bytes.len() >= 3 && bytes[1] == b'[' {
                match bytes[2] {
                    b'A' => Some(Key::Up),
                    b'B' => Some(Key::Down),
                    b'C' => Some(Key::Right),
                    b'D' => Some(Key::Left),
                    b'5' if bytes.get(3) == Some(&b'~') => Some(Key::PageUp),
                    b'6' if bytes.get(3) == Some(&b'~') => Some(Key::PageDown),
                    _ => None,
                }
            } else if bytes.len() >= 3 && bytes[1] == b'O' {
                match bytes[2] {
                    b'A' => Some(Key::Up),
                    b'B' => Some(Key::Down),
                    b'C' => Some(Key::Right),
                    b'D' => Some(Key::Left),
                    _ => None,
                }
            } else if bytes.len() == 1 {
                Some(Key::Esc)
            } else {
                None
            }
        }
        b if b.is_ascii_graphic() || b == b' ' => Some(Key::Char(b as char)),
        _ => None,
    }
}

pub struct RawTerminal {
    orig: libc::termios,
}

impl RawTerminal {
    pub fn enter() -> io::Result<Self> {
        install_panic_restore_hook();
        let mut orig = MaybeUninit::<libc::termios>::zeroed();
        if unsafe { libc::tcgetattr(libc::STDIN_FILENO, orig.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let orig = unsafe { orig.assume_init() };
        let mut raw = orig;
        // Disable ISIG too so Ctrl-C arrives as 0x03 and runs Drop cleanly instead of killing the
        // process while the terminal is still in alt-screen / no-echo mode.
        raw.c_lflag &= !(libc::ICANON | libc::ECHO | libc::ISIG);
        raw.c_cc[libc::VMIN] = 0;
        raw.c_cc[libc::VTIME] = 0;
        if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) } != 0 {
            return Err(io::Error::last_os_error());
        }
        if let Ok(mut saved) = SAVED_TERMIOS.lock() {
            *saved = Some(orig);
        }
        // Construct the RAII guard immediately so any subsequent error restores termios on drop.
        let guard = Self { orig };

        unsafe {
            libc::signal(
                libc::SIGWINCH,
                handle_sigwinch as *const () as libc::sighandler_t,
            );
        }

        let mut out = io::stdout().lock();
        out.write_all(b"\x1b[?1049h\x1b[?25l\x1b[2J")?;
        out.flush()?;
        Ok(guard)
    }

    pub fn poll_key(&self, timeout_ms: i32) -> Option<Key> {
        let mut pfd = libc::pollfd {
            fd: libc::STDIN_FILENO,
            events: libc::POLLIN,
            revents: 0,
        };
        let n = unsafe { libc::poll(&mut pfd, 1, timeout_ms.max(0)) };
        if n > 0 && (pfd.revents & libc::POLLIN) != 0 {
            let mut buf = [0u8; 16];
            let r = unsafe { libc::read(libc::STDIN_FILENO, buf.as_mut_ptr().cast(), buf.len()) };
            if r > 0 {
                return decode_key(&buf[..r as usize]);
            }
        }
        None
    }
}

impl Drop for RawTerminal {
    fn drop(&mut self) {
        if let Ok(mut saved) = SAVED_TERMIOS.lock() {
            *saved = None;
        }
        unsafe {
            let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSADRAIN, &self.orig);
        }
        let mut out = io::stdout().lock();
        let _ = out.write_all(b"\x1b[?25h\x1b[?1049l");
        let _ = out.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_key_covers_navigation_controls_and_malformed_escapes() {
        assert_eq!(decode_key(b""), None);
        assert_eq!(decode_key(&[0x03]), Some(Key::CtrlC));
        assert_eq!(decode_key(b"\r"), Some(Key::Enter));
        assert_eq!(decode_key(b"\n"), Some(Key::Enter));
        assert_eq!(decode_key(b"\t"), Some(Key::Tab));
        assert_eq!(decode_key(&[0x1b]), Some(Key::Esc));
        assert_eq!(decode_key(b"q"), Some(Key::Char('q')));
        assert_eq!(decode_key(b" "), Some(Key::Char(' ')));

        // CSI & SS3 arrow keys + PageUp/PageDown
        assert_eq!(decode_key(b"\x1b[A"), Some(Key::Up));
        assert_eq!(decode_key(b"\x1b[B"), Some(Key::Down));
        assert_eq!(decode_key(b"\x1b[C"), Some(Key::Right));
        assert_eq!(decode_key(b"\x1b[D"), Some(Key::Left));
        assert_eq!(decode_key(b"\x1bOA"), Some(Key::Up));
        assert_eq!(decode_key(b"\x1bOB"), Some(Key::Down));
        assert_eq!(decode_key(b"\x1bOC"), Some(Key::Right));
        assert_eq!(decode_key(b"\x1bOD"), Some(Key::Left));
        assert_eq!(decode_key(b"\x1b[5~"), Some(Key::PageUp));
        assert_eq!(decode_key(b"\x1b[6~"), Some(Key::PageDown));

        // Truncated/unknown escapes & control bytes must return None without panicking
        assert_eq!(decode_key(b"\x1b["), None);
        assert_eq!(decode_key(b"\x1b[5"), None);
        assert_eq!(decode_key(b"\x1b[Z"), None);
        assert_eq!(decode_key(&[0x00]), None);
        assert_eq!(decode_key(&[0xff]), None);
    }
}
