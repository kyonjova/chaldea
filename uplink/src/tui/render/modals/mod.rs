use super::*;

mod benchmark;
mod help_and_confirm;
mod models;
mod services;

pub(super) fn render_modal(
    ctx: &RenderCtx<'_>,
    modal: &Modal,
    cols: usize,
    rows: usize,
) -> Vec<String> {
    match modal {
        Modal::Models { selected } => models::render_models_modal(ctx, *selected, cols, rows),
        Modal::ModelInfo { selected } => models::render_model_info_modal(ctx, *selected, cols),
        Modal::Services { node_tab, selected } => {
            services::render_services_modal(ctx, *node_tab, *selected, cols, rows)
        }
        Modal::Benchmark { scroll } => benchmark::render_benchmark_modal(ctx, *scroll, cols, rows),
        Modal::Help => help_and_confirm::render_help_modal(ctx, cols),
        Modal::Themes { selected, .. } => {
            help_and_confirm::render_themes_modal(ctx, *selected, cols)
        }
        Modal::Confirm {
            title,
            message,
            danger,
            can_drain,
            ..
        } => help_and_confirm::render_confirm_modal(ctx, title, message, *danger, *can_drain, cols),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_logs_card(
    ctx: &RenderCtx<'_>,
    group: &str,
    launch: Option<&str>,
    lines: &[String],
    scroll: usize,
    follow: bool,
    wrap: bool,
    ended: bool,
    w: usize,
    total_rows: usize,
    inlaid: bool,
) -> Vec<String> {
    let t = ctx.theme;
    let vp = logs_card_viewport(w, total_rows);
    let inner = vp.inner_w;
    let visible_rows = vp.visible_rows;
    let mut body = Vec::with_capacity(visible_rows + 1);
    if lines.is_empty() {
        body.push(format!("{}Waiting for log lines…{}", fg(t.muted), RESET));
    } else {
        let mut visual_rows: Vec<(Rgb, String)> = Vec::with_capacity(lines.len());
        for ln in lines {
            let col = if ln.contains("FAILED") || ln.contains("Error:") {
                t.crimson
            } else if ln.contains("[    OK    ]") {
                t.ok
            } else if ln.starts_with("$ ") {
                t.aqua
            } else {
                t.subtext
            };
            if wrap {
                for seg in wrap_plain(ln, inner) {
                    visual_rows.push((col, seg));
                }
            } else {
                visual_rows.push((col, clip_plain(ln, inner)));
            }
        }
        let max_scroll = visual_rows.len().saturating_sub(visible_rows);
        let offset = if follow {
            max_scroll
        } else {
            scroll.min(max_scroll)
        };
        for (col, text) in visual_rows.iter().skip(offset).take(visible_rows) {
            body.push(format!("{}{}{}", fg(*col), text, RESET));
        }
    }
    while body.len() < visible_rows {
        body.push(String::new());
    }
    let status_s = if ended {
        "ended"
    } else if follow {
        "following"
    } else {
        "paused"
    };
    let wrap_s = if wrap { "on" } else { "off" };
    let footer = if inner >= 76 {
        format!(
            "{}[↑/↓/PgUp/PgDn]{} scroll  {}[f]{} follow ({status_s})  {}[w]{} wrap ({wrap_s})  {}[Esc/l]{} close",
            fg(t.aqua),
            fg(t.muted),
            fg(t.aqua),
            fg(t.muted),
            fg(t.aqua),
            fg(t.muted),
            fg(t.aqua),
            fg(t.muted),
        )
    } else {
        format!(
            "{}[↑/↓]{} scroll  {}[f]{} {status_s}  {}[w]{} wrap:{wrap_s}  {}[Esc]{} close",
            fg(t.aqua),
            fg(t.muted),
            fg(t.aqua),
            fg(t.muted),
            fg(t.aqua),
            fg(t.muted),
            fg(t.aqua),
            fg(t.muted),
        )
    };
    body.push(footer);
    let title = format!(" {}{}✦ LOGS: {group}{} ", fg(t.aqua), BOLD, RESET);
    let max_launch = w.saturating_sub(visible_len(&title) + 6);
    let rtag = launch
        .filter(|_| max_launch >= 8)
        .map(|l| format!(" {}{}{} ", fg(t.muted), clip_plain(l, max_launch), RESET))
        .unwrap_or_default();
    if inlaid {
        draw_card(&title, &rtag, &body, w, t.aqua)
    } else {
        draw_modal_card(&title, &rtag, &body, w, t.aqua, t.track_bg)
    }
}
