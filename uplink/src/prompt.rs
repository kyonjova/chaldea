//! Lightweight interactive TTY prompt widgets (zero extra dependencies):
//! - `prompt_path`: line editor with `Tab` filesystem path completion (`~` expansion).
//! - `prompt_checkboxes`: `[x]` / `[ ]` multi-select picker (`↑/↓`, `Space`, `a`, `Enter`).
//! - `prompt_select`: single-select dropdown list (`↑/↓`, `Enter`, `Esc`).
//!
//! All widgets degrade gracefully to standard line prompts when stdin/stdout is not a TTY.

use std::fs;
use std::io::{self, IsTerminal, Write};
use std::mem::MaybeUninit;
use std::path::{Path, PathBuf};

use crate::tui::term::{Decoded, ESC_DISAMBIGUATION_MS, Key, KeyDecoder};

const RESET: &str = "\x1b[0m";
const BOLD: &str = "\x1b[1m";
const DIM: &str = "\x1b[2m";
const CYAN: &str = "\x1b[36m";
const GREEN: &str = "\x1b[32m";
const YELLOW: &str = "\x1b[33m";

struct InlineRawTerm {
    orig: libc::termios,
}

impl InlineRawTerm {
    fn enter() -> io::Result<Self> {
        let mut orig = MaybeUninit::<libc::termios>::zeroed();
        if unsafe { libc::tcgetattr(libc::STDIN_FILENO, orig.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let orig = unsafe { orig.assume_init() };
        let mut raw = orig;
        raw.c_lflag &= !(libc::ICANON | libc::ECHO | libc::ISIG);
        raw.c_cc[libc::VMIN] = 1;
        raw.c_cc[libc::VTIME] = 0;
        if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { orig })
    }
}

impl Drop for InlineRawTerm {
    fn drop(&mut self) {
        unsafe {
            let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSADRAIN, &self.orig);
        }
    }
}

fn term_cols() -> usize {
    let mut ws = MaybeUninit::<libc::winsize>::zeroed();
    if unsafe { libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, ws.as_mut_ptr()) } == 0 {
        let cols = unsafe { ws.assume_init() }.ws_col as usize;
        if cols >= 20 {
            return cols;
        }
    }
    80
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_owned();
    }
    if max_chars == 1 {
        return "…".to_owned();
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

fn read_raw_bytes(buf: &mut [u8]) -> io::Result<usize> {
    let n = unsafe { libc::read(libc::STDIN_FILENO, buf.as_mut_ptr().cast(), buf.len()) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

fn read_decoded_key(decoder: &mut KeyDecoder) -> io::Result<Option<Key>> {
    loop {
        loop {
            match decoder.pop(false) {
                Decoded::Key(k) => return Ok(Some(k)),
                Decoded::Ignored => continue,
                Decoded::NeedMore => break,
            }
        }
        if !decoder.is_empty() {
            let mut pfd = libc::pollfd {
                fd: libc::STDIN_FILENO,
                events: libc::POLLIN,
                revents: 0,
            };
            let ready = unsafe { libc::poll(&mut pfd, 1, ESC_DISAMBIGUATION_MS) };
            if ready > 0 && (pfd.revents & libc::POLLIN) != 0 {
                let mut buf = [0u8; 256];
                let n = read_raw_bytes(&mut buf)?;
                if n > 0 {
                    decoder.push(&buf[..n]);
                    continue;
                }
            }
            match decoder.pop(true) {
                Decoded::Key(k) => return Ok(Some(k)),
                Decoded::Ignored => continue,
                Decoded::NeedMore => return Ok(None),
            }
        }
        let mut buf = [0u8; 256];
        let n = read_raw_bytes(&mut buf)?;
        if n == 0 {
            return Ok(None);
        }
        decoder.push(&buf[..n]);
    }
}

fn home_dir() -> PathBuf {
    crate::util::home_dir_opt().unwrap_or_else(|| PathBuf::from("/root"))
}

fn expand_tilde(input: &str) -> String {
    crate::util::expand_tilde_path(Path::new(input))
        .display()
        .to_string()
}

/// Find filesystem completions for a partially typed path (supporting `~/`).
/// Returns `(completed_input, display_candidates)`.
pub fn complete_path_candidates(input: &str) -> (String, Vec<String>) {
    let had_tilde = input == "~" || input.starts_with("~/");
    let home = home_dir().display().to_string();
    let expanded = expand_tilde(input);

    let (dir_str, prefix) = if expanded.is_empty() {
        (".", "")
    } else if expanded.ends_with('/') {
        (expanded.as_str(), "")
    } else if let Some(idx) = expanded.rfind('/') {
        let d = if idx == 0 { "/" } else { &expanded[..idx] };
        (d, &expanded[idx + 1..])
    } else {
        (".", expanded.as_str())
    };

    let Ok(entries) = fs::read_dir(dir_str) else {
        return (input.to_owned(), Vec::new());
    };

    let mut matches: Vec<(String, bool)> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !prefix.starts_with('.') && name.starts_with('.') {
            continue;
        }
        if name.starts_with(prefix) {
            let is_dir = entry.path().is_dir();
            matches.push((name, is_dir));
        }
    }
    matches.sort_by(|a, b| a.0.cmp(&b.0));

    if matches.is_empty() {
        return (input.to_owned(), Vec::new());
    }

    let rebuild = |leaf: &str, append_slash: bool| -> String {
        let joined = if dir_str == "." && !expanded.starts_with("./") && !expanded.starts_with('/')
        {
            leaf.to_owned()
        } else if dir_str == "/" {
            format!("/{leaf}")
        } else {
            format!("{}/{leaf}", dir_str.trim_end_matches('/'))
        };
        let with_slash = if append_slash && !joined.ends_with('/') {
            format!("{joined}/")
        } else {
            joined
        };
        if had_tilde && let Some(rel) = with_slash.strip_prefix(&home) {
            return format!("~{rel}");
        }
        with_slash
    };

    if matches.len() == 1 {
        let (ref name, is_dir) = matches[0];
        return (rebuild(name, is_dir), Vec::new());
    }

    // Compute longest common prefix among matching names.
    let mut lcp = matches[0].0.clone();
    for (name, _) in &matches[1..] {
        let common_len = lcp
            .char_indices()
            .zip(name.chars())
            .take_while(|((_, a), b)| a == b)
            .last()
            .map(|((idx, ch), _)| idx + ch.len_utf8())
            .unwrap_or(0);
        lcp.truncate(common_len);
    }

    let display: Vec<String> = matches
        .iter()
        .map(|(n, is_dir)| if *is_dir { format!("{n}/") } else { n.clone() })
        .collect();

    if lcp.len() > prefix.len() {
        (rebuild(&lcp, false), display)
    } else {
        (input.to_owned(), display)
    }
}

/// Interactive path prompt with `Tab` completion. Empty Enter returns `default`.
pub fn prompt_path(question: &str, default: &str) -> io::Result<String> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        if default.is_empty() {
            print!("{question}: ");
        } else {
            print!("{question} [{default}]: ");
        }
        io::stdout().flush()?;
        let mut line = String::new();
        io::stdin().read_line(&mut line)?;
        let trimmed = line.trim();
        return Ok(if trimmed.is_empty() {
            default.to_owned()
        } else {
            expand_tilde(trimmed)
        });
    }

    let mut stdout = io::stdout();
    // Print the question + default once on its own line so narrow terminals never wrap-duplicate
    // the prompt text when redrawing the editable input line below.
    if default.is_empty() {
        writeln!(stdout, "{question} {DIM}(Tab completes){RESET}")?;
    } else {
        writeln!(
            stdout,
            "{question} [{default}] {DIM}(Tab completes, Enter keeps default){RESET}"
        )?;
    }
    stdout.flush()?;

    let _raw = InlineRawTerm::enter()?;
    let mut buf = String::new();
    let mut cursor = 0usize; // char index

    let redraw = |out: &mut io::Stdout, buf: &str, cursor: usize| -> io::Result<()> {
        let cols = term_cols();
        // Reserve 4 cols for "  > " + 2 cols safety margin so the input row never wraps.
        let avail = cols.saturating_sub(6).max(16);
        let chars: Vec<char> = buf.chars().collect();
        let total = chars.len();

        let (visible, cursor_in_visible) = if total <= avail {
            (buf.to_owned(), cursor)
        } else {
            // Horizontally scroll around the cursor with a leading '…' marker when scrolled.
            let budget = avail.saturating_sub(1).max(1);
            let start = if cursor < budget {
                0
            } else {
                cursor.saturating_sub(budget)
            };
            let end = (start + budget).min(total);
            let slice: String = chars[start..end].iter().collect();
            if start > 0 {
                (format!("…{slice}"), (cursor - start) + 1)
            } else {
                (slice, cursor)
            }
        };

        write!(out, "\r\x1b[2K  {CYAN}>{RESET} {visible}")?;
        let vis_chars = visible.chars().count();
        let back = vis_chars.saturating_sub(cursor_in_visible);
        if back > 0 {
            write!(out, "\x1b[{back}D")?;
        }
        out.flush()
    };

    redraw(&mut stdout, &buf, cursor)?;

    let mut raw_bytes = [0u8; 32];
    loop {
        let n = read_raw_bytes(&mut raw_bytes)?;
        if n == 0 {
            continue;
        }
        let slice = &raw_bytes[..n];
        match slice[0] {
            0x03 => {
                writeln!(stdout)?;
                return Err(io::Error::new(io::ErrorKind::Interrupted, "aborted"));
            }
            b'\r' | b'\n' => {
                writeln!(stdout)?;
                let trimmed = buf.trim();
                return Ok(if trimmed.is_empty() {
                    default.to_owned()
                } else {
                    expand_tilde(trimmed)
                });
            }
            b'\t' => {
                // If user hasn't typed anything yet and presses Tab, seed with default + `/`.
                if buf.is_empty() && !default.is_empty() {
                    buf = default.to_owned();
                    if Path::new(&expand_tilde(&buf)).is_dir() && !buf.ends_with('/') {
                        buf.push('/');
                    }
                    cursor = buf.chars().count();
                    redraw(&mut stdout, &buf, cursor)?;
                    continue;
                }
                let (completed, candidates) = complete_path_candidates(&buf);
                if completed != buf {
                    buf = completed;
                    cursor = buf.chars().count();
                } else if !candidates.is_empty() {
                    writeln!(stdout)?;
                    let shown: Vec<&str> = candidates.iter().take(16).map(String::as_str).collect();
                    let extra = candidates.len().saturating_sub(shown.len());
                    if extra > 0 {
                        writeln!(
                            stdout,
                            "  {DIM}{}  (+{extra} more){RESET}",
                            shown.join("  ")
                        )?;
                    } else {
                        writeln!(stdout, "  {DIM}{}{RESET}", shown.join("  "))?;
                    }
                }
                redraw(&mut stdout, &buf, cursor)?;
            }
            0x7f | 0x08 => {
                if cursor > 0 {
                    let byte_idx = char_to_byte_idx(&buf, cursor - 1);
                    let end_idx = char_to_byte_idx(&buf, cursor);
                    buf.replace_range(byte_idx..end_idx, "");
                    cursor -= 1;
                    redraw(&mut stdout, &buf, cursor)?;
                }
            }
            0x15 => {
                // Ctrl-U: clear line
                buf.clear();
                cursor = 0;
                redraw(&mut stdout, &buf, cursor)?;
            }
            0x01 => {
                // Ctrl-A: start of line
                cursor = 0;
                redraw(&mut stdout, &buf, cursor)?;
            }
            0x05 => {
                // Ctrl-E: end of line
                cursor = buf.chars().count();
                redraw(&mut stdout, &buf, cursor)?;
            }
            0x1b => {
                if slice.len() >= 3 && (slice[1] == b'[' || slice[1] == b'O') {
                    match slice[2] {
                        b'D' => cursor = cursor.saturating_sub(1),
                        b'C' => cursor = (cursor + 1).min(buf.chars().count()),
                        b'H' => cursor = 0,
                        b'F' => cursor = buf.chars().count(),
                        b'3' if slice.get(3) == Some(&b'~') => {
                            let total = buf.chars().count();
                            if cursor < total {
                                let start = char_to_byte_idx(&buf, cursor);
                                let end = char_to_byte_idx(&buf, cursor + 1);
                                buf.replace_range(start..end, "");
                            }
                        }
                        _ => {}
                    }
                    redraw(&mut stdout, &buf, cursor)?;
                }
            }
            _ => {
                if let Ok(s) = std::str::from_utf8(slice) {
                    let mut changed = false;
                    for ch in s.chars() {
                        if !ch.is_control() {
                            let idx = char_to_byte_idx(&buf, cursor);
                            buf.insert(idx, ch);
                            cursor += 1;
                            changed = true;
                        }
                    }
                    if changed {
                        redraw(&mut stdout, &buf, cursor)?;
                    }
                }
            }
        }
    }
}

fn char_to_byte_idx(s: &str, char_idx: usize) -> usize {
    s.char_indices()
        .nth(char_idx)
        .map_or(s.len(), |(idx, _)| idx)
}

/// Interactive multi-select checkbox picker (`↑/↓` move, `Space` toggle, `a` toggle all, `Enter` confirm).
/// Each item is `(label, description, initially_checked)`. Returns selected indices.
pub fn prompt_checkboxes(title: &str, items: &[(String, String, bool)]) -> io::Result<Vec<usize>> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        let defaults: Vec<usize> = items
            .iter()
            .enumerate()
            .filter_map(|(i, (_, _, checked))| checked.then_some(i))
            .collect();
        return Ok(defaults);
    }

    let mut checked: Vec<bool> = items.iter().map(|(_, _, c)| *c).collect();
    let mut cursor = 0usize;
    let total_lines = items.len() + 2; // header + items + hint

    let _raw = InlineRawTerm::enter()?;
    let mut stdout = io::stdout();
    let mut first_draw = true;
    let mut decoder = KeyDecoder::default();

    loop {
        if !first_draw {
            write!(stdout, "\x1b[{total_lines}A")?;
        }
        first_draw = false;

        let cols = term_cols();
        let title_fit = truncate_chars(title, cols.saturating_sub(2));
        write!(stdout, "\r\x1b[2K{BOLD}{title_fit}{RESET}\r\n")?;
        for (idx, (label, desc, _)) in items.iter().enumerate() {
            let is_cur = idx == cursor;
            let arrow = if is_cur {
                format!("{CYAN}▸{RESET}")
            } else {
                " ".to_owned()
            };
            let box_str = if checked[idx] {
                format!("{GREEN}[x]{RESET}")
            } else {
                format!("{DIM}[ ]{RESET}")
            };
            // Prefix "  ▸ [x] " is 8 display columns.
            let max_label = cols.saturating_sub(10).max(8);
            let label_fit = truncate_chars(label, max_label);
            let label_styled = if is_cur {
                format!("{BOLD}{CYAN}{label_fit}{RESET}")
            } else {
                label_fit.clone()
            };
            let used = 8 + label_fit.chars().count();
            let desc_budget = cols.saturating_sub(used + 4);
            if desc.is_empty() || desc_budget < 4 {
                write!(stdout, "\r\x1b[2K  {arrow} {box_str} {label_styled}\r\n")?;
            } else {
                let desc_fit = truncate_chars(desc, desc_budget);
                write!(
                    stdout,
                    "\r\x1b[2K  {arrow} {box_str} {label_styled} {DIM}— {desc_fit}{RESET}\r\n"
                )?;
            }
        }
        let hint_fit = truncate_chars(
            "[↑/↓] move  [Space] toggle  [a] all/none  [Enter] confirm",
            cols.saturating_sub(4),
        );
        write!(stdout, "\r\x1b[2K  {DIM}{hint_fit}{RESET}\r\n")?;
        stdout.flush()?;

        match read_decoded_key(&mut decoder)? {
            Some(Key::CtrlC) => {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "aborted"));
            }
            Some(Key::Up) | Some(Key::Char('k')) => {
                cursor = if cursor == 0 {
                    items.len() - 1
                } else {
                    cursor - 1
                };
            }
            Some(Key::Down) | Some(Key::Char('j')) => {
                cursor = (cursor + 1) % items.len();
            }
            Some(Key::Char(' ')) => {
                checked[cursor] = !checked[cursor];
            }
            Some(Key::Char('a')) | Some(Key::Char('A')) => {
                let all_on = checked.iter().all(|&c| c);
                checked.fill(!all_on);
            }
            Some(Key::Enter) => {
                let selected: Vec<usize> = checked
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &c)| c.then_some(i))
                    .collect();
                return Ok(selected);
            }
            _ => {}
        }
    }
}

/// Interactive single-select dropdown (`↑/↓` move, `Enter` select, `Esc`/`q` cancel).
pub fn prompt_select(
    title: &str,
    items: &[(String, String)],
    initial: usize,
) -> io::Result<Option<usize>> {
    if items.is_empty() {
        return Ok(None);
    }
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Ok(Some(initial.min(items.len() - 1)));
    }

    let mut cursor = initial.min(items.len() - 1);
    let total_lines = items.len() + 2;

    let _raw = InlineRawTerm::enter()?;
    let mut stdout = io::stdout();
    let mut first_draw = true;
    let mut decoder = KeyDecoder::default();

    loop {
        if !first_draw {
            write!(stdout, "\x1b[{total_lines}A")?;
        }
        first_draw = false;

        let cols = term_cols();
        let title_fit = truncate_chars(title, cols.saturating_sub(2));
        write!(stdout, "\r\x1b[2K{BOLD}{title_fit}{RESET}\r\n")?;
        for (idx, (label, desc)) in items.iter().enumerate() {
            let is_cur = idx == cursor;
            let arrow = if is_cur {
                format!("{CYAN}▸{RESET}")
            } else {
                " ".to_owned()
            };
            // Prefix "  ▸ " is 4 display columns.
            let max_label = cols.saturating_sub(6).max(8);
            let label_fit = truncate_chars(label, max_label);
            let label_styled = if is_cur {
                format!("{BOLD}{CYAN}{label_fit}{RESET}")
            } else {
                label_fit.clone()
            };
            let used = 4 + label_fit.chars().count();
            let desc_budget = cols.saturating_sub(used + 3);
            if desc.is_empty() || desc_budget < 4 {
                write!(stdout, "\r\x1b[2K  {arrow} {label_styled}\r\n")?;
            } else {
                let desc_fit = truncate_chars(desc, desc_budget);
                write!(
                    stdout,
                    "\r\x1b[2K  {arrow} {label_styled}  {YELLOW}{desc_fit}{RESET}\r\n"
                )?;
            }
        }
        let hint_fit = truncate_chars(
            "[↑/↓] move  [Enter] select  [Esc] cancel",
            cols.saturating_sub(4),
        );
        write!(stdout, "\r\x1b[2K  {DIM}{hint_fit}{RESET}\r\n")?;
        stdout.flush()?;

        match read_decoded_key(&mut decoder)? {
            Some(Key::CtrlC) | Some(Key::Esc) | Some(Key::Char('q')) => return Ok(None),
            Some(Key::Up) | Some(Key::Char('k')) => {
                cursor = if cursor == 0 {
                    items.len() - 1
                } else {
                    cursor - 1
                };
            }
            Some(Key::Down) | Some(Key::Char('j')) => {
                cursor = (cursor + 1) % items.len();
            }
            Some(Key::Enter) => return Ok(Some(cursor)),
            _ => {}
        }
    }
}

/// Read one secret line with terminal echo disabled. Returns `None` for an empty line so
/// callers can keep an existing secret or skip an optional one.
pub fn prompt_secret(label: &str, is_set: bool) -> io::Result<Option<String>> {
    let state = if is_set { "currently set" } else { "unset" };
    print!("{label} [{state}] {DIM}(hidden input; Enter to keep){RESET}: ");
    io::stdout().flush()?;
    let mut orig = std::mem::MaybeUninit::<libc::termios>::zeroed();
    let mut restored = false;
    let orig_termios = if unsafe { libc::tcgetattr(libc::STDIN_FILENO, orig.as_mut_ptr()) } == 0 {
        let orig = unsafe { orig.assume_init() };
        let mut no_echo = orig;
        no_echo.c_lflag &= !libc::ECHO;
        if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &no_echo) } == 0 {
            restored = true;
            Some(orig)
        } else {
            None
        }
    } else {
        None
    };
    let mut line = String::new();
    let read_result = io::stdin().read_line(&mut line);
    if restored && let Some(orig) = orig_termios {
        unsafe {
            let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSADRAIN, &orig);
        }
    }
    println!();
    read_result?;
    let trimmed = line.trim();
    Ok((!trimmed.is_empty()).then(|| trimmed.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_completion_completes_unique_and_common_prefix_dirs() {
        let root = std::env::temp_dir().join(format!("chaldea-prompt-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("flare-cores")).unwrap();
        fs::create_dir_all(root.join("flare-models")).unwrap();
        fs::create_dir_all(root.join("other-dir")).unwrap();

        let partial = format!("{}/oth", root.display());
        let (done, cands) = complete_path_candidates(&partial);
        assert_eq!(done, format!("{}/other-dir/", root.display()));
        assert!(cands.is_empty());

        let ambig = format!("{}/fl", root.display());
        let (lcp, cands) = complete_path_candidates(&ambig);
        assert_eq!(lcp, format!("{}/flare-", root.display()));
        assert_eq!(cands, vec!["flare-cores/", "flare-models/"]);

        let _ = fs::remove_dir_all(&root);
    }
}
