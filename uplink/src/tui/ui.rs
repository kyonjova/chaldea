//! 24-bit TrueColor ANSI primitives: pills, gauges, waveforms, cards, overlays, and formatters.
//!
//! Derived from `corona` (https://github.com/original-el8/corona)
//! Copyright 2026 Jason Cook
//! Licensed under the Apache License, Version 2.0 (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: added modal card overlay compositing and TB/GB disk formatting.

use std::f32::consts::FRAC_PI_2;
use std::fmt::Write as _;

use super::theme::{CapStyle, Rgb, Theme, lerp_rgb, sample_gradient};

pub const RESET: &str = "\x1b[0m";
pub const BOLD: &str = "\x1b[1m";

pub const BLOCKS: [char; 9] = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉', '█'];
pub const SPARKS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
pub const STAR_FRAMES: [char; 8] = ['✦', '✧', '✶', '✷', '✸', '✷', '✶', '✧'];

pub fn fg(rgb: Rgb) -> String {
    format!("\x1b[38;2;{};{};{}m", rgb.0, rgb.1, rgb.2)
}

pub fn bg(rgb: Rgb) -> String {
    format!("\x1b[48;2;{};{};{}m", rgb.0, rgb.1, rgb.2)
}

pub fn push_fg(out: &mut String, rgb: Rgb) {
    let _ = write!(out, "\x1b[38;2;{};{};{}m", rgb.0, rgb.1, rgb.2);
}

pub fn push_bg(out: &mut String, rgb: Rgb) {
    let _ = write!(out, "\x1b[48;2;{};{};{}m", rgb.0, rgb.1, rgb.2);
}

/// Column width of an ANSI-styled string, stripping CSI sequences (`\x1b[...<0x40..=0x7E>`).
pub fn visible_len(s: &str) -> usize {
    let bytes = s.as_bytes();
    let mut i = 0;
    let mut width = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'[' {
            i += 2;
            while i < bytes.len() && !(0x40..=0x7E).contains(&bytes[i]) {
                i += 1;
            }
            if i < bytes.len() {
                i += 1;
            }
            continue;
        }
        if let Some(ch) = s[i..].chars().next() {
            width += char_width(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    width
}

fn char_width(ch: char) -> usize {
    let cp = ch as u32;
    if cp == 0 || (0x0300..=0x036F).contains(&cp) {
        0
    } else if (0x1100..=0x115F).contains(&cp)
        || (0x2E80..=0xA4CF).contains(&cp)
        || (0xAC00..=0xD7A3).contains(&cp)
        || (0xF900..=0xFAFF).contains(&cp)
        || (0xFE10..=0xFE6F).contains(&cp)
        || (0xFF00..=0xFF60).contains(&cp)
        || (0x1F300..=0x1FAFF).contains(&cp)
    {
        2
    } else {
        1
    }
}

pub fn pad_ansi(text: &str, width: usize) -> String {
    let v = visible_len(text);
    if v == width {
        return text.to_owned();
    }
    if v < width {
        let mut out = String::with_capacity(text.len() + (width - v));
        out.push_str(text);
        for _ in 0..(width - v) {
            out.push(' ');
        }
        return out;
    }

    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    let mut cur = 0;
    while i < bytes.len() && cur < width {
        if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'[' {
            let start = i;
            i += 2;
            while i < bytes.len() && !(0x40..=0x7E).contains(&bytes[i]) {
                i += 1;
            }
            if i < bytes.len() {
                i += 1;
            }
            out.push_str(&text[start..i]);
            continue;
        }
        if let Some(ch) = text[i..].chars().next() {
            let cw = char_width(ch);
            if cur + cw > width {
                break;
            }
            out.push(ch);
            cur += cw;
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out.push_str(RESET);
    for _ in cur..width {
        out.push(' ');
    }
    out
}

/// Strip ANSI CSI/OSC escape sequences and replace tabs/control characters from untrusted text.
fn sanitize_plain(text: &str) -> String {
    let mut clean = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b {
            if i + 1 < bytes.len() && bytes[i + 1] == b'[' {
                i += 2;
                while i < bytes.len() && !(0x40..=0x7E).contains(&bytes[i]) {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
                continue;
            } else if i + 1 < bytes.len() && bytes[i + 1] == b']' {
                i += 2;
                while i < bytes.len() {
                    if bytes[i] == 0x07 {
                        i += 1;
                        break;
                    }
                    if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
                continue;
            } else {
                i += 1;
                continue;
            }
        }
        if let Some(ch) = text[i..].chars().next() {
            match ch {
                '\t' => clean.push(' '),
                '\r' | '\n' => {}
                c if c.is_control() => {}
                c => clean.push(c),
            }
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    clean
}

/// Sanitize untrusted plain text (stripping ANSI escape sequences and replacing tabs/control
/// chars) and clip to at most `max_w` display columns.
pub fn clip_plain(text: &str, max_w: usize) -> String {
    if max_w == 0 {
        return String::new();
    }
    let clean = sanitize_plain(text);
    let total_w: usize = clean.chars().map(char_width).sum();
    if total_w <= max_w {
        return clean;
    }
    if max_w == 1 {
        return "…".to_owned();
    }
    let mut out = String::with_capacity(clean.len());
    let mut cur = 0;
    for ch in clean.chars() {
        let cw = char_width(ch);
        if cur + cw > max_w - 1 {
            break;
        }
        out.push(ch);
        cur += cw;
    }
    out.push('…');
    out
}

/// Sanitize untrusted plain text and soft-wrap it to at most `max_w` display columns per row,
/// preferring word boundaries (`' '`) and falling back to hard character breaks for long tokens.
///
/// Leading indentation on the first row is budgeted to at most half the viewport width (and
/// strictly less than `max_w`), and consecutive spaces across wrap boundaries are collapsed so
/// long leading or mid-line whitespace runs never emit blank wrapped rows.
pub fn wrap_plain(text: &str, max_w: usize) -> Vec<String> {
    if max_w == 0 {
        return vec![String::new()];
    }
    let clean = sanitize_plain(text);
    if clean.trim().is_empty() {
        return vec![String::new()];
    }
    let leading_spaces = clean.bytes().take_while(|&b| b == b' ').count();
    let max_indent = (max_w / 2).min(max_w.saturating_sub(1));
    let kept_indent = leading_spaces.min(max_indent);
    let body = &clean[leading_spaces..];

    let mut rows = Vec::new();
    let mut cur = " ".repeat(kept_indent);
    let mut cur_w = kept_indent;
    // Byte offset in `cur` right after the last non-leading breakable space on the current row.
    let mut last_space_byte: Option<usize> = None;
    let mut skip_continuation_spaces = false;

    for ch in body.chars() {
        if skip_continuation_spaces {
            if ch == ' ' {
                continue;
            }
            skip_continuation_spaces = false;
        }
        let cw = char_width(ch);
        if cur_w + cw > max_w && !cur.is_empty() {
            if ch == ' ' {
                let trimmed = cur.trim_end_matches(' ');
                if !trimmed.is_empty() {
                    rows.push(trimmed.to_owned());
                }
                cur.clear();
                cur_w = 0;
                last_space_byte = None;
                skip_continuation_spaces = true;
                continue;
            }
            if let Some(split_idx) = last_space_byte {
                let prefix = cur[..split_idx].trim_end_matches(' ');
                let tail = cur[split_idx..].to_owned();
                if !prefix.is_empty() {
                    rows.push(prefix.to_owned());
                }
                cur = tail;
                cur_w = cur.chars().map(char_width).sum();
                last_space_byte = cur.rfind(' ').and_then(|pos| (pos > 0).then_some(pos + 1));
            } else {
                let trimmed = cur.trim_end_matches(' ');
                if !trimmed.is_empty() {
                    rows.push(trimmed.to_owned());
                }
                cur.clear();
                cur_w = 0;
                last_space_byte = None;
            }
        }
        if cw > max_w && cur.is_empty() {
            // Single wide glyph wider than `max_w` (e.g. CJK on 1-col viewport): emit '?' so
            // every returned row obeys `visible_len(row) <= max_w`.
            rows.push("?".to_owned());
            continue;
        }
        if ch == ' ' && cur_w > 0 && cur.bytes().any(|b| b != b' ') {
            cur.push(ch);
            cur_w += cw;
            last_space_byte = Some(cur.len());
        } else {
            cur.push(ch);
            cur_w += cw;
        }
    }
    let tail_trimmed = cur.trim_end_matches(' ');
    if !tail_trimmed.is_empty() || rows.is_empty() {
        rows.push(tail_trimmed.to_owned());
    }
    rows
}

/// Total number of rendered visual rows for `lines` inside a log card of width `inner_w`.
pub fn visual_log_row_count(lines: &[String], wrap: bool, inner_w: usize) -> usize {
    if !wrap {
        return lines.len();
    }
    lines.iter().map(|ln| wrap_plain(ln, inner_w).len()).sum()
}

fn sample_loop(stops: &[Rgb], phase: f32) -> Rgb {
    let m = stops.len();
    let p = phase.rem_euclid(1.0) * (m as f32);
    let i0 = (p as usize) % m;
    let i1 = (i0 + 1) % m;
    lerp_rgb(stops[i0], stops[i1], p.fract())
}

pub fn gradient_text(text: &str, stops: &[Rgb], bold: bool) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.is_empty() {
        return String::new();
    }
    let n = (chars.len().saturating_sub(1)).max(1) as f32;
    let m = (stops.len().saturating_sub(1)).max(1) as f32;
    let mut out = String::with_capacity(text.len() * 20);
    if bold {
        out.push_str(BOLD);
    }
    for (idx, ch) in chars.iter().enumerate() {
        let pos = (idx as f32 / n) * m;
        let i0 = (pos as usize).min(stops.len().saturating_sub(2));
        let col = lerp_rgb(stops[i0], stops[i0 + 1], pos - (i0 as f32));
        push_fg(&mut out, col);
        out.push(*ch);
    }
    out.push_str(RESET);
    out
}

pub fn animated_gradient_text(
    text: &str,
    stops: &[Rgb],
    specular: Rgb,
    now_s: f64,
    speed: f32,
    glint: bool,
) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.is_empty() {
        return String::new();
    }
    let n = chars.len() as f32;
    let cycle = n + 5.0;
    let glint_pos = ((now_s as f32) * 4.2).rem_euclid(cycle);

    let mut out = String::with_capacity(text.len() * 22);
    out.push_str(BOLD);
    for (idx, ch) in chars.iter().enumerate() {
        let phase = (idx as f32 / (n * 1.15).max(1.0)) - (now_s as f32 * speed);
        let mut col = sample_loop(stops, phase);
        if glint {
            let dist = ((idx as f32) - glint_pos).abs();
            if dist < 1.4 {
                let boost = ((dist / 1.4) * FRAC_PI_2).cos().powi(2);
                col = lerp_rgb(col, specular, boost * 0.84);
            }
        }
        push_fg(&mut out, col);
        out.push(*ch);
    }
    out.push_str(RESET);
    out
}

pub fn render_arrow_stream(theme: &Theme, accent: Rgb, now_s: f64, count: usize) -> String {
    let active_idx = ((now_s * 5.0) as usize) % count;
    let trail_idx = (active_idx + count - 1) % count;
    let pulse = 0.5 + 0.5 * ((now_s * 6.5) as f32).sin();

    let mut out = String::with_capacity(count * 24);
    for i in 0..count {
        if i == active_idx {
            let col = lerp_rgb(accent, theme.specular, 0.55 + 0.30 * pulse);
            out.push_str(BOLD);
            push_fg(&mut out, col);
            out.push('▸');
            out.push_str(RESET);
        } else if i == trail_idx {
            let col = lerp_rgb(theme.subtext, accent, 0.85);
            push_fg(&mut out, col);
            out.push('›');
            out.push_str(RESET);
        } else {
            let col = lerp_rgb(theme.border, accent, 0.30);
            push_fg(&mut out, col);
            out.push('›');
            out.push_str(RESET);
        }
    }
    out
}

pub fn render_pill(content: &str, surface: Rgb, caps: CapStyle, tight: bool) -> String {
    let (cl, cr) = caps.caps();
    let bg_seq = bg(surface);
    let body = content.replace(RESET, &format!("{RESET}{bg_seq}"));
    let pad = if tight { "" } else { " " };
    format!(
        "{}{}{}{}{}{}{}{}{}{}{}",
        fg(surface),
        cl,
        RESET,
        bg_seq,
        pad,
        body,
        pad,
        RESET,
        fg(surface),
        cr,
        RESET
    )
}

pub fn render_gauge(
    theme: &Theme,
    used_frac: f32,
    width: usize,
    shimmer_pos: Option<f32>,
) -> String {
    let frac = used_frac.clamp(0.0, 1.0);
    let exact = frac * (width as f32);
    let mut full = exact.floor() as usize;
    let mut rem = ((exact - (full as f32)) * 8.0).round() as usize;
    if rem == 8 {
        full += 1;
        rem = 0;
    }

    let mut out = String::with_capacity(width * 24);
    push_bg(&mut out, theme.track_bg);
    for i in 0..width {
        let pos_t = (i as f32 + 0.5) / (width as f32);
        let color_t = (frac * 0.82).max(pos_t * frac);
        let mut col = sample_gradient(&theme.usage, color_t);

        let filled = i < full || (i == full && rem > 0);
        if filled && let Some(sp) = shimmer_pos {
            let dist = ((i as f32) - sp).abs();
            if dist < 1.35 {
                let boost = ((dist / 1.35) * FRAC_PI_2).cos().powi(2);
                col = lerp_rgb(col, theme.specular, boost * 0.55);
            }
        }

        if i < full {
            push_fg(&mut out, col);
            out.push('█');
        } else if i == full && rem > 0 {
            push_fg(&mut out, col);
            out.push(BLOCKS[rem]);
        } else {
            out.push(' ');
        }
    }
    out.push_str(RESET);
    out
}

pub fn render_stacked_kv_bar(
    theme: &Theme,
    active_frac: f32,
    cached_frac: f32,
    width: usize,
) -> String {
    let width = width.max(4);
    let a_cells = ((active_frac * width as f32).round() as usize).min(width);
    let c_cells = ((cached_frac * width as f32).round() as usize).min(width - a_cells);
    let f_cells = width.saturating_sub(a_cells + c_cells);

    let a_col = if active_frac + cached_frac < 0.85 {
        theme.amber
    } else {
        theme.coral
    };
    let mut out = String::with_capacity(width * 8);
    push_bg(&mut out, theme.track_bg);
    if a_cells > 0 {
        push_fg(&mut out, a_col);
        for _ in 0..a_cells {
            out.push('█');
        }
    }
    if c_cells > 0 {
        push_fg(&mut out, theme.ok);
        for _ in 0..c_cells {
            out.push('▓');
        }
    }
    for _ in 0..f_cells {
        out.push(' ');
    }
    out.push_str(RESET);
    out
}

pub fn render_waveform(
    theme: &Theme,
    samples: &[f32],
    width: usize,
    max_val: f32,
    rows: usize,
) -> Vec<String> {
    let width = width.max(6);
    let start = samples.len().saturating_sub(width);
    let tail = &samples[start..];
    let pad = width - tail.len();
    let scale = max_val.max(1e-6);

    let mut out_rows = Vec::with_capacity(rows);
    for r in 0..rows {
        let low = (rows - 1 - r) as f32 / rows as f32;
        let high = (rows - r) as f32 / rows as f32;
        let mut line = String::with_capacity(width * 20);
        push_bg(&mut line, theme.track_bg);
        if pad > 0 {
            push_fg(&mut line, theme.border);
            let ch = if r == rows - 1 { '·' } else { ' ' };
            for _ in 0..pad {
                line.push(ch);
            }
        }
        for &val in tail {
            let frac = (val / scale).clamp(0.0, 1.0);
            if frac <= low {
                if r == rows - 1 {
                    push_fg(&mut line, theme.idle_bar);
                    line.push('▁');
                } else {
                    line.push(' ');
                }
            } else if frac >= high {
                push_fg(&mut line, sample_gradient(&theme.usage, frac));
                line.push('█');
            } else {
                let local = (frac - low) / (high - low);
                let idx = ((local * 7.0).round() as usize).min(7);
                push_fg(&mut line, sample_gradient(&theme.usage, frac));
                line.push(SPARKS[idx]);
            }
        }
        line.push_str(RESET);
        out_rows.push(line);
    }
    out_rows
}

pub fn draw_card(
    title: &str,
    right_tag: &str,
    body: &[String],
    width: usize,
    border_col: Rgb,
) -> Vec<String> {
    let inner_w = width.saturating_sub(4).max(8);
    let extra = if right_tag.is_empty() { 1 } else { 2 };
    let budget = width.saturating_sub(2 + extra + 1);
    let mut title_owned = title.to_owned();
    let mut rtag_owned = right_tag.to_owned();
    let mut tv = visible_len(&title_owned);
    let mut rv = visible_len(&rtag_owned);
    if tv + rv > budget {
        if !rtag_owned.is_empty() && rv > budget / 2 {
            let cap = (budget / 2).max(1);
            rtag_owned = pad_ansi(&rtag_owned, cap);
            rv = visible_len(&rtag_owned);
        }
        if tv + rv > budget {
            let cap = budget.saturating_sub(rv);
            title_owned = if cap > 0 {
                pad_ansi(&title_owned, cap)
            } else {
                String::new()
            };
            tv = visible_len(&title_owned);
        }
        if tv + rv > budget {
            rtag_owned.clear();
            rv = 0;
        }
    }
    let eff_extra = if rtag_owned.is_empty() { 1 } else { 2 };
    let dashes = width.saturating_sub(2 + tv + rv + eff_extra).max(1);

    let bc = fg(border_col);
    let top = format!(
        "{}╭─{}{}{}{}{}{}{}╮{}",
        bc,
        RESET,
        title_owned,
        bc,
        "─".repeat(dashes),
        RESET,
        rtag_owned,
        if rtag_owned.is_empty() {
            bc.clone()
        } else {
            format!("{bc}─")
        },
        RESET
    );

    let mut lines = Vec::with_capacity(body.len() + 2);
    lines.push(top);
    for ln in body {
        lines.push(format!(
            "{}│{} {} {}│{}",
            bc,
            RESET,
            pad_ansi(ln, inner_w),
            bc,
            RESET
        ));
    }
    lines.push(format!(
        "{}╰{}╯{}",
        bc,
        "─".repeat(width.saturating_sub(2)),
        RESET
    ));
    lines
}

/// Draw a card with a solid dark background surface, suitable for floating modals.
pub fn draw_modal_card(
    title: &str,
    right_tag: &str,
    body: &[String],
    width: usize,
    border_col: Rgb,
    surface: Rgb,
) -> Vec<String> {
    let raw = draw_card(title, right_tag, body, width, border_col);
    let bg_seq = bg(surface);
    raw.into_iter()
        .map(|ln| {
            let filled = ln.replace(RESET, &format!("{RESET}{bg_seq}"));
            format!("{bg_seq}{filled}{RESET}")
        })
        .collect()
}

/// Extract visible columns `[start_col, end_col)` from an ANSI-styled line, preserving
/// active SGR styling across the cut and padding with spaces up to `end_col - start_col`.
fn slice_ansi_cols(s: &str, start_col: usize, end_col: usize) -> String {
    if end_col <= start_col {
        return String::new();
    }
    let want = end_col - start_col;
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut col = 0usize;
    let mut active_sgr = String::new();
    let mut out = String::new();
    let mut emitted_sgr = false;
    let mut written_cols = 0usize;

    while i < bytes.len() && col < end_col {
        if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'[' {
            let seq_start = i;
            i += 2;
            while i < bytes.len() && !(0x40..=0x7E).contains(&bytes[i]) {
                i += 1;
            }
            if i < bytes.len() {
                i += 1;
            }
            let seq = &s[seq_start..i];
            if seq == RESET || seq == "\x1b[m" {
                active_sgr.clear();
            } else if seq.ends_with('m') {
                active_sgr.push_str(seq);
            }
            if col >= start_col && emitted_sgr {
                out.push_str(seq);
            }
            continue;
        }
        let Some(ch) = s[i..].chars().next() else {
            break;
        };
        let cw = char_width(ch);
        i += ch.len_utf8();
        let next_col = col + cw;
        if next_col <= start_col {
            col = next_col;
            continue;
        }
        if col < start_col && next_col > start_col {
            // Wide glyph straddles start_col: emit a space for the visible trailing half.
            if !emitted_sgr {
                out.push_str(&active_sgr);
                emitted_sgr = true;
            }
            out.push(' ');
            written_cols += 1;
            col = next_col;
            continue;
        }
        if next_col > end_col {
            // Wide glyph straddles end_col: pad with space instead of overflowing.
            break;
        }
        if !emitted_sgr {
            out.push_str(&active_sgr);
            emitted_sgr = true;
        }
        out.push(ch);
        written_cols += cw;
        col = next_col;
    }

    if written_cols > 0 {
        out.push_str(RESET);
    }
    if written_cols < want {
        for _ in 0..(want - written_cols) {
            out.push(' ');
        }
    }
    out
}

/// Composite `modal` lines starting at `(start_x, start_y)`, preserving background content
/// to the left and right of the modal.
pub fn overlay_at_pos(
    frame_lines: &mut [String],
    modal: &[String],
    cols: usize,
    start_y: usize,
    start_x: usize,
) {
    if frame_lines.len() <= 2 || modal.is_empty() {
        return;
    }
    let modal_w = visible_len(&modal[0]);
    let pad_l = start_x.min(cols.saturating_sub(modal_w));
    let right_start = (pad_l + modal_w).min(cols);
    for (idx, mline) in modal.iter().enumerate() {
        let y = start_y + idx;
        if y < frame_lines.len() - 1 {
            let bg_line = &frame_lines[y];
            let left = slice_ansi_cols(bg_line, 0, pad_l);
            let right = if right_start < cols {
                slice_ansi_cols(bg_line, right_start, cols)
            } else {
                String::new()
            };
            frame_lines[y] = format!("{left}{mline}{RESET}{right}");
        }
    }
}

/// Composite `modal` lines horizontally centered starting at row `start_y`, preserving
/// background content to the left and right of the modal.
pub fn overlay_at_row(frame_lines: &mut [String], modal: &[String], cols: usize, start_y: usize) {
    if modal.is_empty() {
        return;
    }
    let modal_w = visible_len(&modal[0]);
    let pad_l = cols.saturating_sub(modal_w) / 2;
    overlay_at_pos(frame_lines, modal, cols, start_y, pad_l);
}

/// Center `modal` lines vertically and horizontally over `frame_lines` (keeping header/footer
/// and preserving background content to the left and right of the modal).
pub fn overlay_centered(frame_lines: &mut [String], modal: &[String], cols: usize) {
    if frame_lines.len() <= 2 || modal.is_empty() {
        return;
    }
    let avail_h = frame_lines.len() - 2;
    let start_y = 1 + avail_h.saturating_sub(modal.len()) / 2;
    overlay_at_row(frame_lines, modal, cols, start_y);
}

pub fn hstack_cards(
    left: &[String],
    right: &[String],
    left_w: usize,
    right_w: usize,
    gap: usize,
) -> Vec<String> {
    let max_h = left.len().max(right.len());
    let spacer = " ".repeat(gap);
    let mut out = Vec::with_capacity(max_h);
    for i in 0..max_h {
        let l = left.get(i).cloned().unwrap_or_else(|| " ".repeat(left_w));
        let r = right.get(i).cloned().unwrap_or_else(|| " ".repeat(right_w));
        out.push(format!("{l}{spacer}{r}"));
    }
    out
}

pub fn fmt_gib_pair(used: u64, total: u64) -> (String, String) {
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let ug = (used as f64) / GIB;
    let tg = (total as f64) / GIB;
    let tot_s = if tg >= 10.0 {
        format!("{tg:.0}G")
    } else {
        format!("{tg:.1}G")
    };
    let used_s = if ug < 0.05 {
        "0".to_owned()
    } else if ug < 10.0 {
        format!("{ug:.1}")
    } else {
        format!("{ug:.0}")
    };
    (used_s, tot_s)
}

pub fn fmt_bytes_gib(b: u64) -> String {
    let g = (b as f64) / (1024.0 * 1024.0 * 1024.0);
    if g >= 1024.0 {
        format!("{:.1}T", g / 1024.0)
    } else if g >= 100.0 {
        format!("{g:.0}G")
    } else if g >= 10.0 {
        format!("{g:.1}G")
    } else if g >= 0.1 {
        format!("{g:.2}G")
    } else {
        format!("{:.0}M", (b as f64) / (1024.0 * 1024.0))
    }
}

pub fn fmt_watts(w: f32) -> String {
    if w >= 2000.0 {
        format!("{:.1}kW", w / 1000.0)
    } else if w >= 1000.0 {
        format!("{:.2}kW", w / 1000.0)
    } else {
        format!("{}W", w.round() as u32)
    }
}

pub fn fmt_num(v: f64) -> String {
    if !v.is_finite() {
        return "--".to_owned();
    }
    let a = v.abs();
    if a >= 1_000_000.0 {
        format!("{:.2}M", v / 1_000_000.0)
    } else if a >= 10_000.0 {
        format!("{:.1}k", v / 1_000.0)
    } else if a >= 1_000.0 {
        format!("{:.2}k", v / 1_000.0)
    } else if a >= 100.0 {
        format!("{v:.0}")
    } else if a >= 10.0 {
        format!("{v:.1}")
    } else if (v - v.round()).abs() < 0.05 {
        format!("{v:.0}")
    } else {
        format!("{v:.1}")
    }
}

pub fn fmt_compact_int(v: f64) -> String {
    if !v.is_finite() {
        return "--".to_owned();
    }
    if v >= 1_000_000.0 {
        format!("{:.2}M", v / 1_000_000.0)
    } else if v >= 10_000.0 {
        format!("{:.1}k", v / 1_000.0)
    } else if v >= 1_000.0 {
        format!("{:.2}k", v / 1_000.0)
    } else {
        format!("{}", v.round() as i64)
    }
}

pub fn fmt_uptime(sec: Option<u64>) -> String {
    let Some(s) = sec else {
        return "--".to_owned();
    };
    let (d, rem) = (s / 86400, s % 86400);
    let (h, rem) = (rem / 3600, rem % 3600);
    let (m, sec_r) = (rem / 60, rem % 60);
    if d > 0 {
        format!("{d}d{h}h")
    } else if h > 0 {
        format!("{h}h{m:02}m")
    } else if m > 0 {
        format!("{m}m{sec_r:02}s")
    } else {
        format!("{sec_r}s")
    }
}
