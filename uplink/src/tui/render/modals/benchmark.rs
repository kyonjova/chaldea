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
            let presets = [
                (
                    "1",
                    "smoke",
                    "Endpoint, streaming, hygiene & protocol sanity check",
                    t.aqua,
                ),
                (
                    "2",
                    "quick",
                    "Fast perf sweep (smoke + prefill + decode + mixed)",
                    t.aqua,
                ),
                (
                    "3",
                    "c1 decode",
                    "Single-user (C1) decode tok/s across prose, STEM & code",
                    t.aqua,
                ),
                (
                    "4",
                    "standard",
                    "Full perf sweep (smoke, prefill, concurrency decode, mixed)",
                    t.aqua,
                ),
                (
                    "5",
                    "tetris",
                    "One-shot unbounded HTML5/Canvas/Web Audio Tetris coding test",
                    t.violet,
                ),
                (
                    "6",
                    "hotel",
                    "100-room RGB cycling lights reasoning consistency eval",
                    t.violet,
                ),
                (
                    "7",
                    "lavd",
                    "167-row CSV ticket ledger context & arithmetic eval",
                    t.violet,
                ),
                (
                    "8",
                    "estonia",
                    "Long-context (~700K char) vendor-chain reasoning eval",
                    t.violet,
                ),
                (
                    "9",
                    "needle",
                    "8K-token synthetic needle retrieval via tool call",
                    t.violet,
                ),
                (
                    "0",
                    "tool-eval",
                    "92 multi-turn agentic tool-calling scenarios",
                    t.violet,
                ),
                (
                    "s",
                    "speed-bench",
                    "NVIDIA SPEED-Bench: 11-domain MTP/specdec acceptance τ & tok/s",
                    t.amber,
                ),
                (
                    "t",
                    "speed-tp",
                    "NVIDIA SPEED-Bench Throughput: 1K–100K ISL × entropy × C",
                    t.amber,
                ),
            ];
            let desc_budget = inner.saturating_sub(18);
            for (key, name, blurb, col) in presets {
                let clipped = clip_plain(blurb, desc_budget);
                body.push(format!(
                    "{}[{key}]{} {}{:<11}{}  {}{}{}",
                    fg(col),
                    RESET,
                    fg(t.text),
                    name,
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
                body.push(format!(
                    "{}▸ {}{}",
                    fg(t.ok),
                    clip_plain(hl, inner.saturating_sub(2)),
                    RESET
                ));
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
