//! Multi-node cockpit renderer for `chaldea top`: header, node/GPU silicon cards, Flare
//! engine panel, interactive modals (models switcher, busy confirmation, logs), and footer.
//!
//! Visual layout and gauge/card styling derived from `corona`
//! (https://github.com/original-el8/corona), Copyright 2026 Jason Cook, Apache-2.0
//! (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: multi-node cluster cards, Uplink operation status, saved-group
//! switcher modal, busy-stop confirmation, and launch log viewer.

use std::fmt::Write as _;

use super::state::{ClusterState, GpuView, LiveGroupView, LogsPane, Modal, NodeView};
use super::theme::{CapStyle, Rgb, THEMES, Theme, lerp_rgb, sample_gradient, temp_color};
use super::ui::{
    BOLD, RESET, SPARKS, STAR_FRAMES, animated_gradient_text, bg, clip_plain, draw_card,
    draw_modal_card, fg, fmt_bytes_gib, fmt_compact_int, fmt_gib_pair, fmt_num, fmt_uptime,
    fmt_watts, gradient_text, hstack_cards, overlay_at_pos, overlay_at_row, overlay_centered,
    pad_ansi, render_arrow_stream, render_gauge, render_pill, render_stacked_kv_bar,
    render_waveform, visible_len, wrap_plain,
};

mod flare;
mod header;
mod modals;
mod nodes;

use self::flare::render_flare_panel;
use self::header::render_header;
use self::modals::{render_logs_card, render_modal};
use self::nodes::render_node_card;

pub struct RenderCtx<'a> {
    pub theme: &'a Theme,
    pub caps: CapStyle,
    pub state: &'a ClusterState,
    pub logs: Option<&'a LogsPane>,
    pub modal: Option<&'a Modal>,
    pub toast: Option<&'a (String, bool)>,
    pub paused: bool,
    pub now_s: f64,
}

fn fmt_bps(bps: f64) -> String {
    let bps = bps.max(0.0);
    if bps >= 1024.0 * 1024.0 * 1024.0 {
        format!("{:.1}G", bps / (1024.0 * 1024.0 * 1024.0))
    } else if bps >= 1024.0 * 1024.0 {
        format!("{:.0}M", bps / (1024.0 * 1024.0))
    } else if bps >= 1024.0 {
        format!("{:.0}K", bps / 1024.0)
    } else {
        format!("{bps:.0}B")
    }
}

/// Exact inner viewport dimensions (`inner_w`, `visible_rows`) of the rendered logs card.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct LogsViewport {
    pub(super) inner_w: usize,
    pub(super) visible_rows: usize,
}

/// Output of [`render_frame_with_layout`], pairing the ANSI frame with the exact logs viewport
/// rendered on that frame (when logs are open and visible).
pub(super) struct RenderedFrame {
    pub(super) ansi: String,
    pub(super) logs_viewport: Option<LogsViewport>,
}

/// Compute the inner `(inner_w, visible_rows)` inside a logs card of outer size `(w, total_rows)`.
pub(super) fn logs_card_viewport(w: usize, total_rows: usize) -> LogsViewport {
    LogsViewport {
        inner_w: w.saturating_sub(4).max(1),
        visible_rows: total_rows.saturating_sub(3).max(3),
    }
}

fn overlay_logs_card_size(cols: usize, rows: usize) -> (usize, usize) {
    let cols = cols.max(60);
    let rows = rows.max(16);
    let w = (cols * 3 / 4)
        .clamp(72, 110)
        .min(cols.saturating_sub(4).max(56));
    let h = rows.saturating_sub(6).clamp(8, 28);
    (w, h)
}

/// Pure logs-card geometry shared by [`render_frame_with_layout`] and [`compute_logs_viewport`].
/// Returns `(card_w, card_total_rows, inlaid, LogsViewport)` when the logs card is visible.
pub(super) fn compute_logs_geometry(
    cols: usize,
    rows: usize,
    content_end: usize,
    has_modal: bool,
) -> Option<(usize, usize, bool, LogsViewport)> {
    let cols = cols.max(60);
    let rows = rows.max(16);
    let dock_avail = rows.saturating_sub(1).saturating_sub(content_end);
    if dock_avail >= 6 {
        let left_w = if cols >= 112 {
            ((cols - 2) / 2).max(78).min(cols)
        } else {
            cols
        };
        Some((
            left_w,
            dock_avail,
            true,
            logs_card_viewport(left_w, dock_avail),
        ))
    } else if !has_modal {
        let (w, h) = overlay_logs_card_size(cols, rows);
        Some((w, h, false, logs_card_viewport(w, h)))
    } else {
        None
    }
}

/// Compute the exact logs viewport (`inner_w`, `visible_rows`) for `ctx` at `(cols, rows)` using
/// the same layout pass as [`render_frame`]. Used by keyboard scrolling before a cached frame
/// layout exists (or after a resize).
pub(super) fn compute_logs_viewport(ctx: &RenderCtx<'_>, cols: usize, rows: usize) -> LogsViewport {
    if let Some(vp) = render_frame_with_layout(ctx, cols, rows).logs_viewport {
        return vp;
    }
    let (w, h) = overlay_logs_card_size(cols, rows);
    logs_card_viewport(w, h)
}

pub fn render_frame(ctx: &RenderCtx<'_>, cols: usize, rows: usize) -> String {
    render_frame_with_layout(ctx, cols, rows).ansi
}

pub(super) fn render_frame_with_layout(
    ctx: &RenderCtx<'_>,
    cols: usize,
    rows: usize,
) -> RenderedFrame {
    let cols = cols.max(60);
    let rows = rows.max(16);

    let mut lines: Vec<String> = Vec::with_capacity(rows + 2);
    lines.push(render_header(ctx, cols));
    lines.push(String::new());

    // Node/GPU cards (one card per GPU on each node; 2-column grid for dual-node Spark clusters).
    let cards: Vec<(&NodeView, Option<&GpuView>)> = ctx
        .state
        .nodes
        .iter()
        .flat_map(|node| {
            if node.gpus.is_empty() {
                vec![(node, None)]
            } else {
                node.gpus.iter().map(|g| (node, Some(g))).collect()
            }
        })
        .collect();

    let compact_gpu = rows < 28 || cards.len() > 2;
    let ultra_compact = cards.len() >= 4 && rows < 42;
    if cards.len() >= 2 && cols >= 112 {
        let gap = 2;
        let left_w = (cols - gap) / 2;
        let right_w = cols - gap - left_w;
        let mut i = 0;
        while i < cards.len() {
            if i + 1 < cards.len() {
                let c1 = render_node_card(
                    ctx,
                    cards[i].0,
                    cards[i].1,
                    left_w,
                    compact_gpu,
                    ultra_compact,
                );
                let c2 = render_node_card(
                    ctx,
                    cards[i + 1].0,
                    cards[i + 1].1,
                    right_w,
                    compact_gpu,
                    ultra_compact,
                );
                lines.extend(hstack_cards(&c1, &c2, left_w, right_w, gap));
                i += 2;
            } else {
                lines.extend(render_node_card(
                    ctx,
                    cards[i].0,
                    cards[i].1,
                    cols,
                    compact_gpu,
                    ultra_compact,
                ));
                i += 1;
            }
        }
    } else if !cards.is_empty() {
        for (node, gpu) in cards {
            lines.extend(render_node_card(ctx, node, gpu, cols, true, ultra_compact));
        }
    } else {
        let msg = if let Some(err) = &ctx.state.connection_error {
            format!(
                "{}Connecting to Uplink… ({err}){}",
                fg(ctx.theme.coral),
                RESET
            )
        } else {
            format!(
                "{}Waiting for cluster metrics from Uplink…{}",
                fg(ctx.theme.muted),
                RESET
            )
        };
        lines.extend(draw_card(
            &format!(" {}◇ CLUSTER NODES{} ", fg(ctx.theme.muted), RESET),
            "",
            &[msg],
            cols,
            ctx.theme.border,
        ));
    }

    let remaining = rows.saturating_sub(lines.len() + 2).max(6);
    lines.extend(render_flare_panel(ctx, cols, remaining));
    let content_end = lines.len();

    // Independent inlaid Logs pane: whenever logs are open and there is vertical room below
    // the Flare engine card, inlay on the bottom-left so Spark cards, Flare telemetry, and
    // live logs stay visible simultaneously (even while opening [m] Models, [v] Services, etc.).
    let mut logs_docked_width: Option<usize> = None;
    let mut logs_fallback_overlay: Option<Vec<String>> = None;
    let mut logs_viewport: Option<LogsViewport> = None;
    if let Some(log) = ctx.logs
        && let Some((card_w, card_h, inlaid, vp)) =
            compute_logs_geometry(cols, rows, content_end, ctx.modal.is_some())
    {
        logs_viewport = Some(vp);
        let rendered_card = render_logs_card(
            ctx,
            &log.group,
            log.launch.as_deref(),
            &log.lines,
            log.scroll,
            log.follow,
            log.wrap,
            log.ended,
            card_w,
            card_h,
            inlaid,
        );
        if inlaid {
            lines.extend(rendered_card);
            logs_docked_width = Some(card_w);
        } else {
            logs_fallback_overlay = Some(rendered_card);
        }
    }

    while lines.len() < rows.saturating_sub(1) {
        lines.push(String::new());
    }
    lines.truncate(rows.saturating_sub(1));
    lines.push(render_footer(ctx, cols));

    // Modal overlay (models, services, benchmark, help, themes, confirm) or fallback logs.
    // If logs are docked bottom-left and the modal fits neatly in the bottom-right space,
    // place them side-by-side! Otherwise place below Flare when room allows, else centered.
    if let Some(modal) = ctx.modal {
        let overlay = render_modal(ctx, modal, cols, rows);
        let free_below = rows.saturating_sub(1).saturating_sub(content_end);
        let modal_w = overlay.first().map_or(0, |l| visible_len(l));
        if let Some(lw) = logs_docked_width
            && free_below >= overlay.len()
            && cols >= lw + 2 + modal_w
        {
            let right_space = cols - (lw + 2);
            let start_x = lw + 2 + (right_space - modal_w) / 2;
            let start_y = content_end + (free_below - overlay.len()) / 2;
            overlay_at_pos(&mut lines, &overlay, cols, start_y, start_x);
        } else if free_below >= overlay.len() {
            let start_y = content_end + (free_below - overlay.len()) / 2;
            overlay_at_row(&mut lines, &overlay, cols, start_y);
        } else {
            overlay_centered(&mut lines, &overlay, cols);
        }
    } else if let Some(log_overlay) = logs_fallback_overlay {
        overlay_centered(&mut lines, &log_overlay, cols);
    }

    let mut buf = String::with_capacity(cols * rows * 3);
    buf.push_str("\x1b[H");
    for (idx, ln) in lines.iter().enumerate() {
        if idx > 0 {
            buf.push('\n');
        }
        buf.push_str(&pad_ansi(ln, cols));
    }
    buf.push_str("\x1b[J");
    RenderedFrame {
        ansi: buf,
        logs_viewport,
    }
}

fn format_nodes_compact(nodes: &[String]) -> String {
    if nodes.is_empty() {
        return String::new();
    }
    if nodes.len() == 1 {
        return nodes[0].clone();
    }
    let joined = nodes.join(",");
    if joined.len() <= 24 {
        return format!("{joined} (TP{})", nodes.len());
    }
    format!(
        "{}..{} (TP{})",
        nodes[0],
        nodes[nodes.len() - 1],
        nodes.len()
    )
}

fn render_footer(ctx: &RenderCtx<'_>, cols: usize) -> String {
    let t = ctx.theme;
    if let Some((msg, is_err)) = ctx.toast {
        let col = if *is_err { t.coral } else { t.ok };
        return format!(
            " {}{}▸ {}{}",
            fg(col),
            BOLD,
            clip_plain(msg, cols.saturating_sub(4)),
            RESET
        );
    }

    let mut items = vec![
        ("q", "quit".to_owned()),
        ("m", "models".to_owned()),
        ("l", "logs".to_owned()),
        ("b", "bench".to_owned()),
        ("h", "help".to_owned()),
        ("Space", "pause".to_owned()),
        ("t", format!("theme:{}", t.name)),
        ("r", "reset".to_owned()),
    ];
    if !ctx.state.services.is_empty() {
        items.insert(2, ("v", "services".to_owned()));
    }
    if ctx
        .state
        .operation
        .as_ref()
        .is_some_and(|op| op.state == "running")
    {
        items.insert(3, ("x", "cancel op".to_owned()));
    }
    let sep = format!("  {}·{}  ", fg(t.sep), RESET);
    let mut out = String::new();
    for (idx, (k, v)) in items.iter().enumerate() {
        let seg = format!(
            "{}{}[{k}]{} {}{v}{}",
            fg(t.aqua),
            BOLD,
            RESET,
            fg(t.muted),
            RESET
        );
        let cand = if idx == 0 {
            seg
        } else {
            format!("{out}{sep}{seg}")
        };
        if visible_len(&cand) <= cols.saturating_sub(2) {
            out = cand;
        }
    }
    let pad = cols.saturating_sub(visible_len(&out)) / 2;
    format!("{}{out}", " ".repeat(pad))
}
