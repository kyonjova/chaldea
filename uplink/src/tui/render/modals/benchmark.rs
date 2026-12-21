use super::*;

pub(super) fn render_benchmark_modal(
    ctx: &RenderCtx<'_>,
    scroll: usize,
    cols: usize,
    rows: usize,
) -> Vec<String> {
    let t = ctx.theme;
    let w = cols.saturating_sub(6).clamp(64, 108);
    let h = rows.saturating_sub(4).clamp(16, 36);
    let inner = w.saturating_sub(4);
    let mut body = Vec::new();
    if !ctx.state.benchmark_available {
        body.push(format!(
            "{}astrolabe was not found on the Uplink host (set [astrolabe].program in uplink.toml).{}",
            fg(t.coral),
            RESET
        ));
    } else {
        let compact_menu = ctx.state.benchmark.is_some() && h < 24;
        if compact_menu {
            body.push(format!(
                "{}[1–4]{} perf  {}[5–0]{} evals  {}[s/t]{} speed-bench  {}[x]{} cancel  {}[Esc]{} close",
                fg(t.aqua),
                fg(t.muted),
                fg(t.violet),
                fg(t.muted),
                fg(t.amber),
                fg(t.muted),
                fg(t.coral),
                fg(t.muted),
                fg(t.aqua),
                fg(t.muted),
            ));
        } else {
            let desc_budget = inner.saturating_sub(18);
            for preset in crate::tui::presets::BENCHMARK_PRESETS {
                let col = match preset.tone {
                    crate::tui::presets::PresetTone::Perf => t.aqua,
                    crate::tui::presets::PresetTone::Eval => t.violet,
                    crate::tui::presets::PresetTone::Speed => t.amber,
                };
                let clipped = clip_plain(preset.blurb, desc_budget);
                body.push(format!(
                    "{}[{}]{} {}{:<11}{}  {}{}{}",
                    fg(col),
                    preset.key,
                    RESET,
                    fg(t.text),
                    preset.label,
                    RESET,
                    fg(t.muted),
                    clipped,
                    RESET
                ));
            }
            body.push(String::new());
            body.push(format!(
                "{}[1–0, s, t]{} run   {}[x]{} cancel   {}[↑/↓]{} scroll   {}[Esc]{} close{}",
                fg(t.aqua),
                fg(t.muted),
                fg(t.coral),
                fg(t.muted),
                fg(t.aqua),
                fg(t.muted),
                fg(t.aqua),
                fg(t.muted),
                RESET,
            ));
        }
    }
    if let Some(b) = &ctx.state.benchmark {
        body.push(format!("{}{}{}", fg(t.border), "─".repeat(inner), RESET));
        let st_col = match b.state.as_str() {
            "running" => t.amber,
            "succeeded" => t.ok,
            "cancelled" => t.muted,
            _ => t.crimson,
        };
        body.push(format!(
            "{}status:{} {}{}{} {} ({} / {}){}",
            fg(t.muted),
            RESET,
            fg(st_col),
            BOLD,
            b.state,
            b.group,
            b.profile,
            b.suites.join(","),
            RESET
        ));
        if let Some(err) = &b.error {
            body.push(format!(
                "{}{}{}",
                fg(t.coral),
                clip_plain(err, inner),
                RESET
            ));
        }
        if let Some(parsed) = &b.parsed {
            for hl in &parsed.headline {
                if parsed.timings.is_some() && hl.starts_with("timings:") {
                    continue;
                }
                body.push(format!(
                    "{}▸ {}{}",
                    fg(t.ok),
                    clip_plain(hl, inner.saturating_sub(2)),
                    RESET
                ));
            }
            if let Some(tm) = &parsed.timings {
                let mut parts = Vec::new();
                if let Some(p50) = tm.prompt_ms_p50 {
                    let s = match tm.prompt_ms_p95 {
                        Some(p95) => format!("prefill p50 {p50:.0}ms / p95 {p95:.0}ms"),
                        None => format!("prefill p50 {p50:.0}ms"),
                    };
                    parts.push(s);
                }
                if let Some(p50) = tm.predicted_ms_p50 {
                    let s = match tm.predicted_ms_p95 {
                        Some(p95) => format!("decode p50 {p50:.0}ms / p95 {p95:.0}ms"),
                        None => format!("decode p50 {p50:.0}ms"),
                    };
                    parts.push(s);
                }
                if let Some(tps) = tm.predicted_per_second_mean {
                    parts.push(format!("{tps:.1} tok/s"));
                } else if parts.is_empty()
                    && let Some(pps) = tm.prompt_per_second_mean
                {
                    parts.push(format!("prefill {pps:.1} tok/s"));
                }
                if !parts.is_empty() {
                    let line = format!("timings ({} req): {}", tm.samples, parts.join(" · "));
                    body.push(format!(
                        "{}▸ {}{}",
                        fg(t.aqua),
                        clip_plain(&line, inner.saturating_sub(2)),
                        RESET
                    ));
                }
            }
        }
        let lines_src: Vec<String> = if let Some(card) = &b.discord_card {
            card.lines().map(str::to_owned).collect()
        } else {
            b.log.clone()
        };
        let avail = h.saturating_sub(body.len() + 2).max(4);
        let max_scroll = lines_src.len().saturating_sub(avail);
        let offset = if b.state == "running" {
            max_scroll
        } else {
            scroll.min(max_scroll)
        };
        for ln in lines_src.iter().skip(offset).take(avail) {
            body.push(format!(
                "{}{}{}",
                fg(t.subtext),
                clip_plain(ln, inner),
                RESET
            ));
        }
    }
    let target_tag = ctx
        .state
        .featured_group()
        .map(|(n, _)| format!(" {}target: {n}{} ", fg(t.muted), RESET))
        .unwrap_or_default();
    draw_modal_card(
        &format!(" {}{}✦ ASTROLABE BENCHMARK{} ", fg(t.violet), BOLD, RESET),
        &target_tag,
        &body,
        w,
        t.violet,
        t.track_bg,
    )
}
