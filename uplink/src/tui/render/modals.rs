use super::*;

pub(super) fn render_modal(
    ctx: &RenderCtx<'_>,
    modal: &Modal,
    cols: usize,
    rows: usize,
) -> Vec<String> {
    let t = ctx.theme;
    match modal {
        Modal::Models { selected } => {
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
                let clamped_sel = (*selected).min(total.saturating_sub(1));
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
        Modal::ModelInfo { selected } => {
            let w = (cols.saturating_sub(6)).clamp(58, 108);
            let inner = w.saturating_sub(4);
            let mut body = Vec::new();
            if let Some(g) = ctx.state.saved_groups.get(*selected) {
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
        Modal::Services { node_tab, selected } => {
            let w = (cols.saturating_sub(6)).clamp(64, 136);
            let inner = w.saturating_sub(4);
            let max_visible = rows.saturating_sub(14).max(4);
            let groups = ctx.state.service_node_groups();
            let mut body = Vec::new();

            if ctx.state.services.is_empty() {
                body.push(format!(
                    "{}No auxiliary services configured (add [[service]] to uplink.toml or run `chaldea service add`).{}",
                    fg(t.muted),
                    RESET
                ));
            } else {
                let active_tab = (*node_tab).min(groups.len().saturating_sub(1));
                let active_col = &groups[active_tab].1;
                let clamped_sel = if active_col.is_empty() {
                    0
                } else {
                    (*selected).min(active_col.len() - 1)
                };
                let selected_svc = active_col.get(clamped_sel).copied();

                let short_svc_label =
                    |svc: &crate::services::ServiceStatus, node: &str| -> String {
                        let suffix = format!("-{node}");
                        if let Some(stripped) = svc.id.strip_suffix(&suffix)
                            && !stripped.is_empty()
                        {
                            return stripped.to_owned();
                        }
                        svc.id.clone()
                    };

                let sep_w = 3usize; // " │ "
                let col_count = groups.len();
                let can_columns = (2..=4).contains(&col_count)
                    && inner >= col_count * 18 + (col_count - 1) * sep_w;

                if can_columns {
                    let col_w = (inner - (col_count - 1) * sep_w) / col_count;
                    let sep = format!(" {}│{} ", fg(t.border), RESET);

                    // Header row: one vertical tab header per node
                    let mut hdr_cells = Vec::with_capacity(col_count);
                    for (ci, (node_name, svcs)) in groups.iter().enumerate() {
                        let is_tab = ci == active_tab;
                        let ready_n = svcs.iter().filter(|s| s.state == "ready").count();
                        let count_str = format!("{ready_n}/{}", svcs.len());
                        let name_budget = col_w.saturating_sub(count_str.len() + 3).max(4);
                        let name_clip = clip_plain(node_name, name_budget);
                        let cell = if is_tab {
                            let raw = format!(
                                "{}{}▸ {name_clip}{} {}{count_str}{}",
                                fg(t.aqua),
                                BOLD,
                                RESET,
                                fg(t.subtext),
                                RESET
                            );
                            format!("{}{}{}", bg(t.hero_bg), pad_ansi(&raw, col_w), RESET)
                        } else {
                            let raw = format!("{}  {name_clip} {count_str}{}", fg(t.muted), RESET);
                            pad_ansi(&raw, col_w)
                        };
                        hdr_cells.push(cell);
                    }
                    body.push(hdr_cells.join(&sep));

                    // Divider row
                    let div_cells: Vec<String> = (0..col_count)
                        .map(|ci| {
                            let col = if ci == active_tab { t.aqua } else { t.border };
                            format!("{}{}{}", fg(col), "─".repeat(col_w), RESET)
                        })
                        .collect();
                    let div_sep = format!("{}─┼─{}", fg(t.border), RESET);
                    body.push(div_cells.join(&div_sep));

                    // Service rows aligned vertically inside each node column
                    let tallest = groups
                        .iter()
                        .map(|(_, v)| v.len())
                        .max()
                        .unwrap_or(1)
                        .clamp(1, max_visible);

                    for r in 0..tallest {
                        let mut row_cells = Vec::with_capacity(col_count);
                        for (ci, (node_name, svcs)) in groups.iter().enumerate() {
                            let is_tab = ci == active_tab;
                            let cell = if let Some(s) = svcs.get(r) {
                                let is_sel = is_tab && r == clamped_sel;
                                let marker = if is_sel { "▸" } else { " " };
                                let (dot, dot_col) = match s.state.as_str() {
                                    "ready" if s.busy => ("●", t.amber),
                                    "ready" => ("●", t.ok),
                                    "starting" => ("◐", t.amber),
                                    _ => ("○", t.muted),
                                };
                                let st_tag = match s.state.as_str() {
                                    "ready" if s.busy => "busy",
                                    "ready" => "ready",
                                    "starting" => "start",
                                    _ => "stop",
                                };
                                let lbl = short_svc_label(s, node_name);
                                let lbl_budget = col_w.saturating_sub(5 + st_tag.len() + 1).max(4);
                                let lbl_clip = clip_plain(&lbl, lbl_budget);
                                let name_col = if is_sel {
                                    t.specular
                                } else if is_tab {
                                    t.text
                                } else {
                                    t.subtext
                                };
                                let raw = format!(
                                    "{}{marker}{} {}{dot}{} {}{lbl_clip}{} {}{st_tag}{}",
                                    fg(t.aqua),
                                    RESET,
                                    fg(dot_col),
                                    RESET,
                                    fg(name_col),
                                    RESET,
                                    fg(dot_col),
                                    RESET
                                );
                                if is_sel {
                                    format!("{}{}{}", bg(t.hero_bg), pad_ansi(&raw, col_w), RESET)
                                } else {
                                    pad_ansi(&raw, col_w)
                                }
                            } else if r == 0 && svcs.is_empty() {
                                pad_ansi(&format!("{}  (none){}", fg(t.muted), RESET), col_w)
                            } else {
                                " ".repeat(col_w)
                            };
                            row_cells.push(cell);
                        }
                        body.push(row_cells.join(&sep));
                    }
                } else {
                    // Narrow terminal or >4 nodes: horizontal tab strip + vertical list for active node
                    let mut tabs = Vec::with_capacity(col_count);
                    for (ci, (node_name, svcs)) in groups.iter().enumerate() {
                        let ready_n = svcs.iter().filter(|s| s.state == "ready").count();
                        if ci == active_tab {
                            tabs.push(format!(
                                "{}{}[{node_name} {ready_n}/{}]{}",
                                fg(t.aqua),
                                BOLD,
                                svcs.len(),
                                RESET
                            ));
                        } else {
                            tabs.push(format!(
                                "{} {node_name} {ready_n}/{} {}",
                                fg(t.muted),
                                svcs.len(),
                                RESET
                            ));
                        }
                    }
                    body.push(tabs.join(" "));
                    body.push(format!("{}{}{}", fg(t.border), "─".repeat(inner), RESET));

                    let (node_name, svcs) = &groups[active_tab];
                    if svcs.is_empty() {
                        body.push(format!(
                            "{}  No services configured on {node_name}.{}",
                            fg(t.muted),
                            RESET
                        ));
                    } else {
                        for (idx, s) in svcs.iter().take(max_visible).enumerate() {
                            let is_sel = idx == clamped_sel;
                            let marker = if is_sel { "▸" } else { " " };
                            let (dot, dot_col) = match s.state.as_str() {
                                "ready" if s.busy => ("●", t.amber),
                                "ready" => ("●", t.ok),
                                "starting" => ("◐", t.amber),
                                _ => ("○", t.muted),
                            };
                            let name_col = if is_sel { t.specular } else { t.text };
                            let line = format!(
                                "{}{}{marker} {}{dot}{} {}{:<18}{} {}{:<8}{} {}{:<8}{}",
                                fg(t.aqua),
                                BOLD,
                                fg(dot_col),
                                RESET,
                                fg(name_col),
                                clip_plain(&s.id, 18),
                                RESET,
                                fg(dot_col),
                                s.state,
                                RESET,
                                fg(t.muted),
                                s.driver,
                                RESET,
                            );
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
                    }
                }

                // Selected service detail strip (full id, driver, url, queue/models)
                body.push(format!("{}{}{}", fg(t.border), "─".repeat(inner), RESET));
                if let Some(s) = selected_svc {
                    let mut parts = vec![
                        format!("{}{}{}", fg(t.text), s.id, RESET),
                        format!("{}{}{}", fg(t.muted), s.driver, RESET),
                        format!("{}{}{}", fg(t.subtext), s.url, RESET),
                    ];
                    if s.kind == "comfy" && s.busy {
                        parts.push(format!(
                            "{}({} act, {} q){}",
                            fg(t.amber),
                            s.running,
                            s.pending,
                            RESET
                        ));
                    } else if let Some(first_model) = s.models.first() {
                        parts.push(format!("{}{}{}", fg(t.aqua), first_model, RESET));
                    } else if let Some(ms) = s.latency_ms {
                        parts.push(format!("{}{ms}ms{}", fg(t.muted), RESET));
                    }
                    body.push(parts.join("  "));
                } else {
                    body.push(format!(
                        "{}No services on {} — press ←/→ to switch node.{}",
                        fg(t.muted),
                        groups[active_tab].0,
                        RESET
                    ));
                }
            }

            body.push(String::new());
            body.push(format!(
                "{}[←/→]{} node  {}[↑/↓]{} select  {}[Enter]{} start/stop  {}[l]{} logs  {}[Esc]{} close",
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
                &format!(" {}{}✦ AUXILIARY SERVICES{} ", fg(t.aqua), BOLD, RESET),
                &format!(" {} ", ctx.state.services.len()),
                &body,
                w,
                t.aqua,
                t.pill_bg,
            )
        }
        Modal::Benchmark { scroll } => {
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
                    (*scroll).min(max_scroll)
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
        Modal::Help => {
            let w = cols.saturating_sub(6).clamp(64, 114);
            let inner = w.saturating_sub(4);
            let mut body = Vec::new();

            let left_rows: [(&str, &str); 10] = [
                ("m", "Models & saved groups launcher / switcher"),
                ("v", "Aux services (←/→ node tab, ↑/↓ service, l logs)"),
                ("b", "Astrolabe benchmarks (1–0, s/t SPEED-Bench)"),
                ("l", "Live logs for featured serving group"),
                ("s", "Stop featured group ([d] graceful drain in confirm)"),
                ("x", "Cancel running cluster op or benchmark"),
                (
                    "Tab",
                    "Cycle featured group when 2+ models serve (or [ / ])",
                ),
                ("Space", "Pause / resume live telemetry updates"),
                ("r", "Reset session peak tok/s counters"),
                ("q", "Quit chaldea top (or Ctrl-C)"),
            ];

            let theme_val = format!("theme: {} (press [t] for theme list)", t.name);
            let caps_val = format!(
                "pill endcaps: {} (press [c] now to toggle)",
                ctx.caps.name()
            );
            let right_rows: [(&str, String); 10] = [
                ("t", theme_val),
                ("c", caps_val),
                ("", String::new()),
                ("CLI", "── Day-2 Settings & Operations ──".to_owned()),
                (
                    "config",
                    "chaldea config (TUI menu: ntfy, paths, SSH, topo)".to_owned(),
                ),
                (
                    "doctor",
                    "chaldea doctor (Orbit, RDMA, TLS, SSH preflight)".to_owned(),
                ),
                (
                    "svc",
                    "chaldea service list|add|rm (GPU microservices)".to_owned(),
                ),
                (
                    "key",
                    "chaldea key new|reset|list|revoke (API keys)".to_owned(),
                ),
                (
                    "status",
                    "chaldea uplink status|stop (daemon health)".to_owned(),
                ),
                (
                    "remove",
                    "chaldea uninstall (prompts to keep/purge config)".to_owned(),
                ),
            ];

            if inner >= 94 {
                let sep_w = 3usize;
                let lw = (inner - sep_w) / 2;
                let rw = inner - sep_w - lw;
                let sep = format!(" {}│{} ", fg(t.border), RESET);

                body.push(format!(
                    "{}{sep}{}",
                    pad_ansi(
                        &format!("{}{}COCKPIT KEYBINDINGS{}", fg(t.aqua), BOLD, RESET),
                        lw
                    ),
                    pad_ansi(
                        &format!("{}{}DISPLAY SETTINGS & CLI{}", fg(t.violet), BOLD, RESET),
                        rw
                    ),
                ));
                body.push(format!(
                    "{}{}─┼─{}{}",
                    fg(t.border),
                    "─".repeat(lw),
                    "─".repeat(rw),
                    RESET
                ));

                for i in 0..left_rows.len() {
                    let (lk, ld) = left_rows[i];
                    let lcell = format!(
                        "{}[{:<5}]{} {}{}{}",
                        fg(t.aqua),
                        lk,
                        RESET,
                        fg(t.subtext),
                        clip_plain(ld, lw.saturating_sub(8)),
                        RESET
                    );
                    let (rk, rd) = &right_rows[i];
                    let rcell = if rk.is_empty() {
                        String::new()
                    } else if *rk == "CLI" {
                        format!("{}{}{}{}", fg(t.amber), BOLD, clip_plain(rd, rw), RESET)
                    } else if matches!(*rk, "t" | "c") {
                        format!(
                            "{}[{rk}]{} {}{}{}",
                            fg(t.violet),
                            RESET,
                            fg(t.text),
                            clip_plain(rd, rw.saturating_sub(4)),
                            RESET
                        )
                    } else {
                        format!(
                            "{}{:<6}{} {}{}{}",
                            fg(t.muted),
                            rk,
                            RESET,
                            fg(t.subtext),
                            clip_plain(rd, rw.saturating_sub(7)),
                            RESET
                        )
                    };
                    body.push(format!(
                        "{}{sep}{}",
                        pad_ansi(&lcell, lw),
                        pad_ansi(&rcell, rw)
                    ));
                }
            } else {
                body.push(format!(
                    "{}{}COCKPIT KEYBINDINGS{}",
                    fg(t.aqua),
                    BOLD,
                    RESET
                ));
                for (lk, ld) in left_rows {
                    body.push(format!(
                        "{}[{:<5}]{} {}{}{}",
                        fg(t.aqua),
                        lk,
                        RESET,
                        fg(t.subtext),
                        clip_plain(ld, inner.saturating_sub(8)),
                        RESET
                    ));
                }
                body.push(String::new());
                body.push(format!("{}{}DISPLAY & CLI{}", fg(t.violet), BOLD, RESET));
                body.push(format!(
                    "{}[t]{} {}{}  {}[c]{} {}{}",
                    fg(t.violet),
                    fg(t.text),
                    t.name,
                    RESET,
                    fg(t.violet),
                    fg(t.text),
                    ctx.caps.name(),
                    RESET
                ));
                body.push(format!(
                    "{}CLI: chaldea config · doctor · service · key · uplink status{}",
                    fg(t.muted),
                    RESET
                ));
            }

            body.push(String::new());
            body.push(format!(
                "{}[t]{} themes   {}[c]{} toggle caps   {}[m/v/b]{} jump to panel   {}[Esc/h]{} close{}",
                fg(t.violet),
                fg(t.muted),
                fg(t.violet),
                fg(t.muted),
                fg(t.aqua),
                fg(t.muted),
                fg(t.aqua),
                fg(t.muted),
                RESET
            ));

            draw_modal_card(
                &format!(" {}{}✦ CHALDEA HELP & SETTINGS{} ", fg(t.aqua), BOLD, RESET),
                &format!(" {} ", t.name),
                &body,
                w,
                t.aqua,
                t.pill_bg,
            )
        }
        Modal::Themes { selected, .. } => {
            let w = cols.saturating_sub(8).clamp(62, 92);
            let inner = w.saturating_sub(4);
            let clamped = (*selected).min(THEMES.len().saturating_sub(1));
            let mut body = Vec::with_capacity(THEMES.len() + 3);
            for (idx, th) in THEMES.iter().enumerate() {
                let is_sel = idx == clamped;
                let marker = if is_sel { "▸" } else { " " };
                let swatch = format!(
                    "{}██{}██{}██{}██{}",
                    fg(th.aqua),
                    fg(th.violet),
                    fg(th.ok),
                    fg(th.coral),
                    RESET
                );
                let name_col = if is_sel { t.specular } else { t.text };
                let desc_budget = inner.saturating_sub(26);
                let line = format!(
                    "{}{}{marker}{} {swatch} {}{:<11}{} {}{}{}",
                    fg(t.aqua),
                    BOLD,
                    RESET,
                    fg(name_col),
                    th.name,
                    RESET,
                    fg(t.muted),
                    clip_plain(th.desc, desc_budget),
                    RESET
                );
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
            body.push(String::new());
            body.push(format!(
                "{}[↑/↓]{} live preview   {}[Enter]{} apply & save   {}[Esc]{} cancel{}",
                fg(t.aqua),
                fg(t.muted),
                fg(t.aqua),
                fg(t.muted),
                fg(t.aqua),
                fg(t.muted),
                RESET
            ));
            draw_modal_card(
                &format!(" {}{}✦ COLOR THEMES{} ", fg(t.violet), BOLD, RESET),
                &format!(" {} ", THEMES.len()),
                &body,
                w,
                t.violet,
                t.pill_bg,
            )
        }
        Modal::Confirm {
            title,
            message,
            danger,
            can_drain,
            ..
        } => {
            let w = (cols.saturating_sub(10)).clamp(50, 78);
            let inner = w.saturating_sub(4);
            let accent = if *danger { t.crimson } else { t.amber };
            let mut body = Vec::new();
            for chunk in wrap_plain(message, inner) {
                body.push(format!("{}{}{}", fg(t.text), chunk, RESET));
            }
            body.push(String::new());
            if *can_drain {
                body.push(format!(
                    "{}{}[d]{} drain & stop   {}{}[y]{} force now   {}[n / Esc]{} cancel",
                    fg(t.aqua),
                    BOLD,
                    fg(t.subtext),
                    fg(accent),
                    BOLD,
                    fg(t.subtext),
                    fg(t.muted),
                    RESET
                ));
            } else {
                body.push(format!(
                    "{}{}[y]{} confirm   {}[n / Esc]{} cancel",
                    fg(accent),
                    BOLD,
                    fg(t.subtext),
                    fg(t.muted),
                    RESET
                ));
            }
            draw_modal_card(
                &format!(" {}{}⚠ {title}{} ", fg(accent), BOLD, RESET),
                "",
                &body,
                w,
                accent,
                t.pill_bg,
            )
        }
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
    ended: bool,
    w: usize,
    total_rows: usize,
    inlaid: bool,
) -> Vec<String> {
    let t = ctx.theme;
    let inner = w.saturating_sub(4);
    let visible_rows = total_rows.saturating_sub(3).max(3);
    let max_scroll = lines.len().saturating_sub(visible_rows);
    let offset = if follow {
        max_scroll
    } else {
        scroll.min(max_scroll)
    };
    let mut body = Vec::with_capacity(visible_rows + 1);
    if lines.is_empty() {
        body.push(format!("{}Waiting for log lines…{}", fg(t.muted), RESET));
    } else {
        for ln in lines.iter().skip(offset).take(visible_rows) {
            let col = if ln.contains("FAILED") || ln.contains("Error:") {
                t.crimson
            } else if ln.contains("[    OK    ]") {
                t.ok
            } else if ln.starts_with("$ ") {
                t.aqua
            } else {
                t.subtext
            };
            body.push(format!("{}{}{}", fg(col), clip_plain(ln, inner), RESET));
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
    body.push(format!(
        "{}[↑/↓/PgUp/PgDn]{} scroll  {}[f]{} follow ({status_s})  {}[Esc/l]{} close",
        fg(t.aqua),
        fg(t.muted),
        fg(t.aqua),
        fg(t.muted),
        fg(t.aqua),
        fg(t.muted),
    ));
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
