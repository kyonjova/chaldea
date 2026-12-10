//! Raw terminal management (RAII alt-screen, cbreak input, TIOCGWINSZ, SIGWINCH, key decoding).
//!
//! Derived from `corona` (https://github.com/original-el8/corona)
//! Copyright 2026 Jason Cook
//! Licensed under the Apache License, Version 2.0 (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: added ANSI escape sequence decoding (`Up`, `Down`, `PageUp`,
//! `PageDown`, `Enter`, `Esc`) for interactive menus and log scrolling.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io::{self, Write};
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, Once};
use std::time::{Duration, Instant};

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

/// Maximum time to wait for trailing bytes of a split ANSI escape sequence before treating a lone
/// `0x1b` as `Key::Esc`.
pub const ESC_DISAMBIGUATION_MS: i32 = 15;
/// Bounds buffered parameter/intermediate bytes for a single CSI sequence before entering
/// discard-to-terminator mode so an unterminated or overlong CSI cannot grow the queue.
const MAX_CSI_LEN: usize = 64;
/// Bounds buffered payload bytes for OSC/DCS/APC string sequences before entering
/// discard-to-terminator mode.
const MAX_STRING_SEQ_LEN: usize = 256;
const READ_CHUNK_BYTES: usize = 256;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum DiscardMode {
    #[default]
    None,
    /// Skipping remaining parameter/intermediate bytes of an overlong CSI until its final byte.
    CsiFinal,
    /// Skipping remaining payload of an overlong OSC/DCS/APC string until `ST` (`ESC \`) or `BEL`.
    StringSeq { allow_bel: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decoded {
    Key(Key),
    Ignored,
    NeedMore,
}

/// Incremental byte-stream ANSI key decoder.
///
/// Preserves unread bytes across `read(2)` chunk boundaries so rapid escape-sequence bursts (such
/// as free-wheel mouse scrolling emitting concatenated `\x1b[B` arrows, SGR/X10 mouse reports,
/// SS3 arrows, OSC/DCS/APC strings, or Alt+key pairs) can never split mid-sequence and
/// misinterpret trailing bytes like `'B'` as printable shortcuts.
#[derive(Default, Debug)]
pub struct KeyDecoder {
    buf: VecDeque<u8>,
    discard: DiscardMode,
}

impl KeyDecoder {
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend(bytes.iter().copied());
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty() && self.discard == DiscardMode::None
    }

    fn drain_n(&mut self, count: usize) {
        let n = count.min(self.buf.len());
        self.buf.drain(..n);
    }

    /// Decode and consume the next token from the queue.
    ///
    /// When `flush_incomplete` is `false`, a trailing partial escape sequence (lone `0x1b`,
    /// incomplete CSI/SS3/X10/OSC/DCS) returns `Decoded::NeedMore` without consuming bytes so the
    /// caller can wait briefly for the rest of the sequence. When `flush_incomplete` is `true`, a
    /// lone `0x1b` resolves to `Decoded::Key(Key::Esc)` and any truncated escape sequence is
    /// discarded as `Decoded::Ignored`.
    pub fn pop(&mut self, flush_incomplete: bool) -> Decoded {
        match self.discard {
            DiscardMode::None => {}
            DiscardMode::CsiFinal => return self.continue_discard_csi(flush_incomplete),
            DiscardMode::StringSeq { allow_bel } => {
                return self.continue_discard_string(allow_bel, flush_incomplete);
            }
        }
        let Some(&first) = self.buf.front() else {
            return Decoded::NeedMore;
        };
        match first {
            0x03 => {
                self.buf.pop_front();
                Decoded::Key(Key::CtrlC)
            }
            b'\r' | b'\n' => {
                self.buf.pop_front();
                Decoded::Key(Key::Enter)
            }
            b'\t' => {
                self.buf.pop_front();
                Decoded::Key(Key::Tab)
            }
            0x1b => self.pop_escape(flush_incomplete),
            b if b.is_ascii_graphic() || b == b' ' => {
                self.buf.pop_front();
                Decoded::Key(Key::Char(b as char))
            }
            _ => {
                self.buf.pop_front();
                Decoded::Ignored
            }
        }
    }

    fn continue_discard_csi(&mut self, flush_incomplete: bool) -> Decoded {
        while let Some(&b) = self.buf.front() {
            if (0x20..=0x3f).contains(&b) {
                self.buf.pop_front();
                continue;
            }
            self.discard = DiscardMode::None;
            if b != 0x1b {
                // Consume the CSI final byte (0x40..=0x7e) or invalid non-ESC byte.
                self.buf.pop_front();
            }
            return Decoded::Ignored;
        }
        if flush_incomplete {
            self.discard = DiscardMode::None;
            Decoded::Ignored
        } else {
            Decoded::NeedMore
        }
    }

    fn continue_discard_string(&mut self, allow_bel: bool, flush_incomplete: bool) -> Decoded {
        while let Some(&b) = self.buf.front() {
            if allow_bel && b == 0x07 {
                self.buf.pop_front();
                self.discard = DiscardMode::None;
                return Decoded::Ignored;
            }
            if b == 0x1b {
                if self.buf.len() < 2 {
                    if flush_incomplete {
                        self.buf.pop_front();
                        self.discard = DiscardMode::None;
                        return Decoded::Ignored;
                    }
                    return Decoded::NeedMore;
                }
                self.discard = DiscardMode::None;
                if self.buf[1] == b'\\' {
                    // Consume ST (`ESC \`).
                    self.drain_n(2);
                }
                // Otherwise leave the new ESC in the buffer for normal decoding.
                return Decoded::Ignored;
            }
            self.buf.pop_front();
        }
        if flush_incomplete {
            self.discard = DiscardMode::None;
            Decoded::Ignored
        } else {
            Decoded::NeedMore
        }
    }

    fn pop_escape(&mut self, flush_incomplete: bool) -> Decoded {
        if self.buf.len() == 1 {
            if flush_incomplete {
                self.buf.pop_front();
                return Decoded::Key(Key::Esc);
            }
            return Decoded::NeedMore;
        }

        match self.buf[1] {
            b'[' => self.pop_csi(flush_incomplete),
            b'O' => self.pop_ss3(flush_incomplete),
            // OSC (`ESC ] ... BEL` or `ST`): consume payload whole so titles/clipboard replies
            // never leak printable characters into the key stream.
            b']' => self.pop_string_seq(true, flush_incomplete),
            // DCS (`ESC P`), APC (`ESC _`), PM (`ESC ^`), SOS (`ESC X`): ST-terminated strings.
            b'P' | b'_' | b'^' | b'X' => self.pop_string_seq(false, flush_incomplete),
            0x1b => {
                // Double-Esc: emit the first Esc and leave the second in the queue.
                self.buf.pop_front();
                Decoded::Key(Key::Esc)
            }
            _ => {
                // Alt+key or 2-byte escape sequence: consume both bytes so trailing printable
                // characters (e.g. Alt+B) never leak as bare shortcuts.
                self.drain_n(2);
                Decoded::Ignored
            }
        }
    }

    fn pop_string_seq(&mut self, allow_bel: bool, flush_incomplete: bool) -> Decoded {
        let mut i = 2;
        while i < self.buf.len() {
            let b = self.buf[i];
            if allow_bel && b == 0x07 {
                self.drain_n(i + 1);
                return Decoded::Ignored;
            }
            if b == 0x1b {
                if i + 1 >= self.buf.len() {
                    if flush_incomplete {
                        let len = self.buf.len();
                        self.drain_n(len);
                        return Decoded::Ignored;
                    }
                    return Decoded::NeedMore;
                }
                if self.buf[i + 1] == b'\\' {
                    self.drain_n(i + 2);
                } else {
                    // Resynchronize before a new ESC sequence.
                    self.drain_n(i);
                }
                return Decoded::Ignored;
            }
            i += 1;
            if i >= MAX_STRING_SEQ_LEN {
                self.drain_n(i);
                self.discard = DiscardMode::StringSeq { allow_bel };
                return self.continue_discard_string(allow_bel, flush_incomplete);
            }
        }
        if flush_incomplete {
            let len = self.buf.len();
            self.drain_n(len);
            Decoded::Ignored
        } else {
            Decoded::NeedMore
        }
    }

    fn pop_csi(&mut self, flush_incomplete: bool) -> Decoded {
        for i in 2..self.buf.len() {
            let b = self.buf[i];
            // Legacy X10/normal mouse report: `ESC [ M <cb> <cx> <cy>` (6 bytes total).
            // The 3 payload bytes can be printable ASCII (including `'B'`), so consume them all.
            if i == 2 && b == b'M' {
                if self.buf.len() < 6 {
                    if flush_incomplete {
                        let stop = (3..self.buf.len())
                            .find(|&idx| self.buf[idx] == 0x1b)
                            .unwrap_or(self.buf.len());
                        self.drain_n(stop);
                        return Decoded::Ignored;
                    }
                    return Decoded::NeedMore;
                }
                self.drain_n(6);
                return Decoded::Ignored;
            }
            if (0x40..=0x7e).contains(&b) {
                let len = i + 1;
                let key = match len {
                    3 => match b {
                        b'A' => Some(Key::Up),
                        b'B' => Some(Key::Down),
                        b'C' => Some(Key::Right),
                        b'D' => Some(Key::Left),
                        _ => None,
                    },
                    4 if b == b'~' => match self.buf[2] {
                        b'5' => Some(Key::PageUp),
                        b'6' => Some(Key::PageDown),
                        _ => None,
                    },
                    _ => None,
                };
                self.drain_n(len);
                return key.map_or(Decoded::Ignored, Decoded::Key);
            }
            if (0x20..=0x3f).contains(&b) {
                if i + 1 >= MAX_CSI_LEN {
                    self.drain_n(i + 1);
                    self.discard = DiscardMode::CsiFinal;
                    return self.continue_discard_csi(flush_incomplete);
                }
                continue;
            }
            // Unexpected byte inside CSI: resynchronize before a new ESC, otherwise drop through it.
            if b == 0x1b {
                self.drain_n(i);
            } else {
                self.drain_n(i + 1);
            }
            return Decoded::Ignored;
        }

        if flush_incomplete {
            let len = self.buf.len();
            self.drain_n(len);
            Decoded::Ignored
        } else {
            Decoded::NeedMore
        }
    }

    fn pop_ss3(&mut self, flush_incomplete: bool) -> Decoded {
        if self.buf.len() < 3 {
            if flush_incomplete {
                let len = self.buf.len();
                self.drain_n(len);
                return Decoded::Ignored;
            }
            return Decoded::NeedMore;
        }
        let third = self.buf[2];
        if third == 0x1b {
            self.drain_n(2);
            return Decoded::Ignored;
        }
        self.drain_n(3);
        match third {
            b'A' => Decoded::Key(Key::Up),
            b'B' => Decoded::Key(Key::Down),
            b'C' => Decoded::Key(Key::Right),
            b'D' => Decoded::Key(Key::Left),
            _ => Decoded::Ignored,
        }
    }
}

#[cfg(test)]
pub fn decode_key(bytes: &[u8]) -> Option<Key> {
    let mut decoder = KeyDecoder::default();
    decoder.push(bytes);
    match decoder.pop(true) {
        Decoded::Key(k) => Some(k),
        Decoded::Ignored | Decoded::NeedMore => None,
    }
}

pub struct RawTerminal {
    orig: libc::termios,
    decoder: RefCell<KeyDecoder>,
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
        let guard = Self {
            orig,
            decoder: RefCell::new(KeyDecoder::default()),
        };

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
        let deadline = Instant::now() + Duration::from_millis(timeout_ms.max(0) as u64);

        loop {
            loop {
                match self.decoder.borrow_mut().pop(false) {
                    Decoded::Key(k) => return Some(k),
                    Decoded::Ignored => continue,
                    Decoded::NeedMore => break,
                }
            }

            let pending_escape = !self.decoder.borrow().is_empty();
            let wait_ms = if pending_escape {
                ESC_DISAMBIGUATION_MS
            } else {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() && timeout_ms > 0 {
                    return None;
                }
                remaining.as_millis().min(i32::MAX as u128) as i32
            };

            let mut pfd = libc::pollfd {
                fd: libc::STDIN_FILENO,
                events: libc::POLLIN,
                revents: 0,
            };
            let n = unsafe { libc::poll(&mut pfd, 1, wait_ms) };
            if n > 0 && (pfd.revents & libc::POLLIN) != 0 {
                let mut buf = [0u8; READ_CHUNK_BYTES];
                let r =
                    unsafe { libc::read(libc::STDIN_FILENO, buf.as_mut_ptr().cast(), buf.len()) };
                if r > 0 {
                    self.decoder.borrow_mut().push(&buf[..r as usize]);
                    continue;
                }
                if pending_escape && let Decoded::Key(k) = self.decoder.borrow_mut().pop(true) {
                    return Some(k);
                }
                return None;
            }
            if n == 0 {
                if pending_escape {
                    match self.decoder.borrow_mut().pop(true) {
                        Decoded::Key(k) => return Some(k),
                        Decoded::Ignored => continue,
                        Decoded::NeedMore => return None,
                    }
                }
                return None;
            }
            // Interrupted (e.g. SIGWINCH) or poll error: let the render loop handle resize/refresh.
            return None;
        }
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

    fn drain_chunked(stream: &[u8], chunk_size: usize) -> Vec<Key> {
        let mut decoder = KeyDecoder::default();
        let mut keys = Vec::new();
        for chunk in stream.chunks(chunk_size) {
            decoder.push(chunk);
            loop {
                match decoder.pop(false) {
                    Decoded::Key(k) => keys.push(k),
                    Decoded::Ignored => continue,
                    Decoded::NeedMore => break,
                }
            }
        }
        loop {
            match decoder.pop(true) {
                Decoded::Key(k) => keys.push(k),
                Decoded::Ignored => continue,
                Decoded::NeedMore => break,
            }
        }
        keys
    }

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

    #[test]
    fn free_wheel_scroll_bursts_never_leak_b_shortcut() {
        // Reproduces rapid alt-screen scroll-down emitting 100 concatenated `\x1b[B` sequences
        // split across 16-byte (previous bug boundary), 7-byte, 2-byte, and 1-byte reads.
        let mut burst = Vec::new();
        for _ in 0..100 {
            burst.extend_from_slice(b"\x1b[B");
        }
        for chunk_size in [1, 2, 3, 7, 16, 64, 256] {
            let keys = drain_chunked(&burst, chunk_size);
            assert_eq!(
                keys.len(),
                100,
                "chunk_size={chunk_size} expected 100 Down keys"
            );
            assert!(
                keys.iter().all(|&k| k == Key::Down),
                "chunk_size={chunk_size} leaked non-Down key: {keys:?}"
            );
        }
    }

    #[test]
    fn sgr_and_x10_mouse_wheel_bursts_are_consumed_without_leaking_chars() {
        // SGR mouse wheel up/down + legacy X10 mouse report whose payload literally contains `'B'`.
        let mut stream = Vec::new();
        for _ in 0..25 {
            stream.extend_from_slice(b"\x1b[<64;42;12M\x1b[<65;42;12M\x1b[M B5");
        }
        stream.push(b'q');

        for chunk_size in [1, 2, 5, 16, 32] {
            let keys = drain_chunked(&stream, chunk_size);
            assert_eq!(
                keys,
                vec![Key::Char('q')],
                "chunk_size={chunk_size} leaked mouse bytes into key events"
            );
        }
    }

    #[test]
    fn standalone_esc_double_esc_and_alt_key_behave_cleanly() {
        let mut decoder = KeyDecoder::default();
        decoder.push(b"\x1b");
        assert_eq!(decoder.pop(false), Decoded::NeedMore);
        assert_eq!(decoder.pop(true), Decoded::Key(Key::Esc));
        assert_eq!(decoder.pop(true), Decoded::NeedMore);

        // Double Esc emits two Esc keys.
        assert_eq!(drain_chunked(b"\x1b\x1b", 2), vec![Key::Esc, Key::Esc]);

        // Alt+B (`\x1bB`) must be ignored rather than triggering `'B'` (Astrolabe Benchmark).
        assert_eq!(drain_chunked(b"\x1bB", 2), Vec::<Key>::new());
    }

    #[test]
    fn osc_and_dcs_sequences_do_not_leak_payloads_into_keys() {
        let mut stream = Vec::new();
        // OSC title containing 'B' (BEL-terminated)
        stream.extend_from_slice(b"\x1b]0;Benchmark\x07");
        // OSC 52 clipboard reply containing 'B' (ST-terminated), longer than MAX_STRING_SEQ_LEN
        stream.extend_from_slice(b"\x1b]52;c;");
        stream.extend(std::iter::repeat_n(b'B', 320));
        stream.extend_from_slice(b"\x1b\\");
        // DCS reply containing 'B' (ST-terminated)
        stream.extend_from_slice(b"\x1bP+q42B\x1b\\");
        // Legitimate trailing key must survive intact
        stream.push(b'q');

        for chunk_size in [1, 2, 5, 16, 64, 512] {
            let keys = drain_chunked(&stream, chunk_size);
            assert_eq!(
                keys,
                vec![Key::Char('q')],
                "chunk_size={chunk_size} leaked OSC/DCS payload bytes"
            );
        }
    }

    #[test]
    fn overlong_csi_discards_until_final_byte_without_leaking_tail() {
        let mut stream = Vec::new();
        stream.extend_from_slice(b"\x1b[");
        stream.extend(std::iter::repeat_n(b'0', 120));
        stream.push(b'm');
        stream.push(b'q');

        for chunk_size in [1, 7, 16, 64, 256] {
            let keys = drain_chunked(&stream, chunk_size);
            assert_eq!(
                keys,
                vec![Key::Char('q')],
                "chunk_size={chunk_size} leaked overlong CSI tail"
            );
        }
    }
}
