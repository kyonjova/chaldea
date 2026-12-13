use super::*;

pub(super) fn render_models_modal(
    ctx: &RenderCtx<'_>,
    selected: usize,
    cols: usize,
    rows: usize,
) -> Vec<String> {
    let t = ctx.theme;
    let w = (cols.saturating_sub(8)).clamp(54, 92);
    let inner = w.saturating_sub(4);
    let max_visible_models = rows.saturating_sub(12).max(4);
    let mut body = Vec::new();
    if ctx.state.saved_groups.is_empty() {
        body.push(format!(
            "{}No saved groups reported by Uplink yet.{}",
            fg(t.muted),
            RESET
        ));
    } else {
        let total = ctx.state.saved_groups.len();
        let clamped_sel = selected.min(total.saturating_sub(1));
        let win_start = if total <= max_visible_models {
            0
        } else {
            clamped_sel
                .saturating_sub(max_visible_models / 2)
                .min(total - max_visible_models)
        };
        let win_end = (win_start + max_visible_models).min(total);
        if win_start > 0 {
            body.push(format!(
                "{}  ↑ {win_start} more above{}",
                fg(t.muted),
                RESET
            ));
        }
        for (idx, g) in ctx
            .state
            .saved_groups
            .iter()
            .enumerate()
            .skip(win_start)
            .take(win_end - win_start)
        {
            let is_sel = idx == clamped_sel;
            let marker = if is_sel { "▸" } else { " " };
            let (dot, dot_col, state_s) = match &g.launch {
                Some(l) if l.serving => ("●", t.ok, "serving"),
                Some(_) => ("◐", t.amber, "loading"),
                None => ("○", t.muted, "stopped"),
            };
            let busy_s = g
                .launch
                .as_ref()
                .and_then(|l| match (l.active, l.pending) {
                    (Some(a), Some(p)) if a + p > 0 => {
                        Some(format!(" {}({a} act, {p} q){}", fg(t.amber), RESET))
                    }
                    _ => None,
                })
                .unwrap_or_default();
            let model_s = g
                .model
                .as_deref()
                .or_else(|| {
                    ctx.state
                        .groups
                        .get(&g.name)
                        .and_then(|lg| lg.model.as_deref())
                })
                .unwrap_or("--");
            let nodes_plain = format_nodes_compact(&g.nodes);
            let nodes_col_w = if inner >= 72 && !nodes_plain.is_empty() {
                nodes_plain.chars().count().min(28) + 2
            } else {
                0
            };
            let model_max = inner.saturating_sub(36 + nodes_col_w).max(10);
            let name_col = if is_sel { t.specular } else { t.text };
            let left = format!(
                "{}{}{marker} {}{dot}{} {}{:<12}{} {}{:<8}{} {}{}{}{busy_s}",
                fg(t.aqua),
                BOLD,
                fg(dot_col),
                RESET,
                fg(name_col),
                g.name,
                RESET,
                fg(dot_col),
                state_s,
                RESET,
                fg(t.subtext),
                clip_plain(model_s, model_max),
                RESET,
            );
            let line = if nodes_col_w > 0 {
                let clipped_nodes = clip_plain(&nodes_plain, 28);
                let right = format!("{}{clipped_nodes}{}", fg(t.cyan), RESET);
                let left_w = visible_len(&left);
                let right_w = visible_len(&right);
                let gap = inner.saturating_sub(left_w + right_w).max(1);
                format!("{left}{}{right}", " ".repeat(gap))
            } else {
                left
            };
            if is_sel {
                body.push(format!(
                    "{}{}{}",
                    bg(t.hero_bg),
                    pad_ansi(&line, inner),
                    RESET
                ));
            } else {
                body.push(line);
            }
        }
        if win_end < total {
            body.push(format!(
                "{}  ↓ {} more below{}",
                fg(t.muted),
                total - win_end,
                RESET
            ));
        }
    }
    if let Some(op) = &ctx.state.operation {
        body.push(String::new());
        let op_col = match op.state.as_str() {
            "running" => t.amber,
            "failed" => t.crimson,
            _ => t.ok,
        };
        let mut line = format!(
            "{}last op:{} {}{} {} ({}/{}){}",
            fg(t.muted),
            RESET,
            fg(op_col),
            op.kind,
            op.group,
            op.state,
            op.phase,
            RESET
        );
        if let Some(err) = &op.error {
            line.push_str(&format!(" — {}", clip_plain(err, 36)));
        }
        body.push(line);
    }
    body.push(String::new());
    body.push(format!(
        "{}[↑/↓]{} select  {}[Enter]{} start/switch  {}[s]{} stop  {}[i]{} info  {}[l]{} logs  {}[Esc]{} close",
        fg(t.aqua),
        fg(t.muted),
        fg(t.aqua),
        fg(t.muted),
        fg(t.aqua),
        fg(t.muted),
        fg(t.aqua),
        fg(t.muted),
        fg(t.aqua),
        fg(t.muted),
        fg(t.aqua),
        fg(t.muted),
    ));
    draw_modal_card(
        &format!(" {}{}✦ SAVED MODELS{} ", fg(t.aqua), BOLD, RESET),
        &format!(" {} ", ctx.state.cluster),
        &body,
        w,
        t.aqua,
        t.pill_bg,
    )
}

pub(super) fn render_model_info_modal(
    ctx: &RenderCtx<'_>,
    selected: usize,
    cols: usize,
) -> Vec<String> {
    let t = ctx.theme;
    let w = (cols.saturating_sub(6)).clamp(58, 108);
    let inner = w.saturating_sub(4);
    let mut body = Vec::new();
    if let Some(g) = ctx.state.saved_groups.get(selected) {
        let model_s = g
            .model
            .as_deref()
            .or_else(|| {
                ctx.state
                    .groups
                    .get(&g.name)
                    .and_then(|lg| lg.model.as_deref())
            })
            .unwrap_or("--");
        let nodes_s = if g.nodes.is_empty() {
            "--".to_owned()
        } else {
            format!("{} (TP{})", g.nodes.join(", "), g.nodes.len())
        };
        body.push(format!(
            "{}group:{} {}{}{}  {}state:{} {}{}{}",
            fg(t.muted),
            RESET,
            fg(t.specular),
            g.name,
            RESET,
            fg(t.muted),
            RESET,
            fg(if g.state == "running" {
                t.ok
            } else {
                t.subtext
            }),
            g.state,
            RESET
        ));
        body.push(format!(
            "{}model:{} {}{}{}",
            fg(t.muted),
            RESET,
            fg(t.text),
            clip_plain(model_s, inner.saturating_sub(8)),
            RESET
        ));
        body.push(format!(
            "{}nodes:{} {}{}{}",
            fg(t.muted),
            RESET,
            fg(t.cyan),
            clip_plain(&nodes_s, inner.saturating_sub(8)),
            RESET
        ));
        if let Some(u) = &g.url {
            body.push(format!(
                "{}url:{}   {}{}{}",
                fg(t.muted),
                RESET,
                fg(t.blue),
                clip_plain(u, inner.saturating_sub(8)),
                RESET
            ));
        }
        if let Some(core) = &g.core {
            body.push(format!(
                "{}core:{}  {}{}{}",
                fg(t.muted),
                RESET,
                fg(t.subtext),
                clip_plain(core, inner.saturating_sub(8)),
                RESET
            ));
        }
        body.push(String::new());
        body.push(format!("{}Saved run command:{}", fg(t.aqua), RESET));
        let cmd = g.command.as_deref().unwrap_or_else(|| {
            g.core
                .as_deref()
                .unwrap_or("(no saved command found in orbit.toml)")
        });
        for line in wrap_plain(cmd, inner.saturating_sub(2).max(20)) {
            body.push(format!("  {}{line}{}", fg(t.text), RESET));
        }
    } else {
        body.push(format!("{}No saved group selected.{}", fg(t.muted), RESET));
    }
    body.push(String::new());
    body.push(format!(
        "{}[↑/↓]{} prev/next group  {}[i / Esc]{} back to Saved Models",
        fg(t.aqua),
        fg(t.muted),
        fg(t.aqua),
        fg(t.muted),
    ));
    draw_modal_card(
        &format!(" {}{}✦ GROUP COMMAND & INFO{} ", fg(t.aqua), BOLD, RESET),
        &format!(" {} ", ctx.state.cluster),
        &body,
        w,
        t.aqua,
        t.pill_bg,
    )
}
