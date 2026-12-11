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
    render_waveform, visible_len,
};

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

pub fn render_frame(ctx: &RenderCtx<'_>, cols: usize, rows: usize) -> String {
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
    if let Some(log) = ctx.logs {
        let dock_avail = rows.saturating_sub(1).saturating_sub(content_end);
        if dock_avail >= 6 {
            let left_w = if cols >= 112 {
                ((cols - 2) / 2).max(78).min(cols)
            } else {
                cols
            };
            lines.extend(render_logs_card(
                ctx,
                &log.group,
                log.launch.as_deref(),
                &log.lines,
                log.scroll,
                log.follow,
                log.ended,
                left_w,
                dock_avail,
                true,
            ));
            logs_docked_width = Some(left_w);
        } else if ctx.modal.is_none() {
            let w = (cols * 3 / 4)
                .clamp(72, 110)
                .min(cols.saturating_sub(4).max(56));
            let h = rows.saturating_sub(6).clamp(8, 28);
            logs_fallback_overlay = Some(render_logs_card(
                ctx,
                &log.group,
                log.launch.as_deref(),
                &log.lines,
                log.scroll,
                log.follow,
                log.ended,
                w,
                h,
                false,
            ));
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
    buf
}

fn render_header(ctx: &RenderCtx<'_>, cols: usize) -> String {
    let t = ctx.theme;
    let st = ctx.state;
    let any_gpu_hot = st
        .nodes
        .iter()
        .flat_map(|n| &n.gpus)
        .any(|g| g.utilization.unwrap_or(0) >= 10);
    let flare_busy = st.featured_group().is_some_and(|(_, g)| {
        g.latest
            .as_ref()
            .is_some_and(|p| p.active > 0 || p.generation_tps > 1.0 || p.prefill_tps > 1.0)
    });
    let op_running = st
        .operation
        .as_ref()
        .is_some_and(|op| op.state == "running")
        || st.benchmark.as_ref().is_some_and(|b| b.state == "running");
    let alive = !ctx.paused && (any_gpu_hot || flare_busy || op_running);

    let star = if ctx.paused {
        '◇'
    } else {
        STAR_FRAMES[((ctx.now_s * 4.5) as usize) % STAR_FRAMES.len()]
    };
    let star_col = if alive {
        lerp_rgb(
            t.aqua,
            t.specular,
            0.5 + 0.5 * ((ctx.now_s * 5.0) as f32).sin(),
        )
    } else {
        t.aqua
    };
    let brand_word = if alive {
        animated_gradient_text("CHALDEA", &t.brand, t.specular, ctx.now_s, 0.50, true)
    } else {
        gradient_text("CHALDEA", &t.brand, true)
    };
    let brand_arrows = if alive {
        format!(" {}", render_arrow_stream(t, t.aqua, ctx.now_s, 3))
    } else {
        String::new()
    };
    let hero_pill = render_pill(
        &format!(
            "{}{}{}{} {}{}",
            fg(star_col),
            BOLD,
            star,
            RESET,
            brand_word,
            brand_arrows
        ),
        t.hero_bg,
        ctx.caps,
        false,
    );

    let cluster_name = if st.cluster.is_empty() {
        "uplink"
    } else {
        &st.cluster
    };
    let hex = if !st.connected {
        '○'
    } else if alive && ((ctx.now_s * 2.5) as usize).is_multiple_of(2) {
        '⬢'
    } else {
        '⬡'
    };
    let cluster_pill = render_pill(
        &if st.connected {
            gradient_text(&format!("{hex} {cluster_name}"), &t.silicon, true)
        } else {
            format!("{}{hex} {cluster_name} (offline){}", fg(t.coral), RESET)
        },
        t.pill_bg,
        ctx.caps,
        false,
    );

    // Aggregate cluster RAM + controller CPU / total silicon power when available.
    let mut sys_parts = Vec::new();
    if let Some(host) = st.nodes.iter().find_map(|n| n.host.as_ref()) {
        let c_col = sample_gradient(&t.usage, host.cpu_pct / 100.0);
        let mut cpu_s = format!(
            "{}CPU{} {}{}{:.0}%{}",
            fg(t.subtext),
            RESET,
            fg(c_col),
            BOLD,
            host.cpu_pct,
            RESET
        );
        if let Some(ct) = host.cpu_temp_c
            && (cols >= 120 || ct >= 75.0)
        {
            let _ = write!(cpu_s, " {}{:.0}°{}", fg(temp_color(t, ct)), ct, RESET);
        }
        sys_parts.push(cpu_s);
    }
    let total_mem: u64 = st.nodes.iter().filter_map(|n| n.memory_total).sum();
    let free_mem: u64 = st.nodes.iter().filter_map(|n| n.memory_free).sum();
    if total_mem > 0 {
        let used = total_mem.saturating_sub(free_mem);
        let (us, ts) = fmt_gib_pair(used, total_mem);
        let mf = used as f32 / total_mem as f32;
        let m_col = sample_gradient(&t.usage, mf);
        sys_parts.push(format!(
            "{}MEM{} {}{}{}{}{}/{}{}",
            fg(t.subtext),
            RESET,
            fg(m_col),
            BOLD,
            us,
            RESET,
            fg(t.muted),
            ts,
            RESET
        ));
    }
    if let Some(ups) = &st.ups {
        let on_batt = ups.on_battery == Some(true);
        let wall_label = match (ups.estimated_load_w, ups.load_pct) {
            (Some(w), Some(p)) => Some(format!("{} UPS ({p}%)", fmt_watts(w as f32))),
            (Some(w), None) => Some(format!("{} UPS", fmt_watts(w as f32))),
            (None, Some(p)) => Some(format!("{p}% UPS")),
            (None, None) => None,
        };
        if ups.connection_state == "ok"
            && let Some(label) = wall_label
        {
            let base_p = if on_batt || ups.low_battery == Some(true) {
                t.crimson
            } else if ups.load_pct.is_some_and(|p| p >= 80) {
                t.coral
            } else {
                t.amber
            };
            let bolt_col = if alive {
                lerp_rgb(
                    base_p,
                    t.specular,
                    0.35 + 0.35 * ((ctx.now_s * 4.8) as f32).sin(),
                )
            } else {
                base_p
            };
            let batt_tag = if on_batt {
                ups.battery_charge
                    .map(|c| format!(" OB {c}%"))
                    .unwrap_or_else(|| " OB".to_owned())
            } else {
                String::new()
            };
            sys_parts.push(format!(
                "{}{}↯ {label}{batt_tag}{}",
                fg(bolt_col),
                BOLD,
                RESET
            ));
        } else if matches!(ups.connection_state.as_str(), "stale" | "unreachable") {
            sys_parts.push(format!(
                "{}UPS {}{}",
                fg(t.muted),
                ups.connection_state,
                RESET
            ));
        }
    }
    let sep = format!(" {}·{} ", fg(t.sep), RESET);
    let sys_pill = if sys_parts.is_empty() {
        String::new()
    } else {
        render_pill(&sys_parts.join(&sep), t.pill_bg, ctx.caps, false)
    };

    // Right side: active operation OR active Flare pill + theme/pause state.
    let status_pill = if let Some(op) = st.operation.as_ref().filter(|o| o.state == "running") {
        let arrows = render_arrow_stream(t, t.amber, ctx.now_s, 3);
        render_pill(
            &format!(
                "{}{} {}{} {} ({}){}",
                arrows,
                RESET,
                fg(t.amber),
                BOLD,
                op.kind,
                op.phase,
                RESET
            ),
            t.hero_bg,
            ctx.caps,
            false,
        )
    } else if let Some(b) = st.benchmark.as_ref().filter(|b| b.state == "running") {
        let arrows = render_arrow_stream(t, t.violet, ctx.now_s, 3);
        render_pill(
            &format!(
                "{}{} {}{}BENCH ({}){}",
                arrows,
                RESET,
                fg(t.violet),
                BOLD,
                b.profile,
                RESET
            ),
            t.hero_bg,
            ctx.caps,
            false,
        )
    } else if let Some((name, grp)) = st.featured_group() {
        let pulse = 0.5 + 0.5 * ((ctx.now_s * 4.5) as f32).sin();
        let dot_col = if grp.serving {
            lerp_rgb(t.ok, t.specular, pulse * 0.5)
        } else {
            t.amber
        };
        let state_lbl = if grp.serving { "SERVING" } else { "LOADING" };
        let up = fmt_uptime(Some(grp.uptime_seconds));
        render_pill(
            &format!(
                "{}{}●{} {}{}{}{} {}{}{} {}{}{}",
                fg(dot_col),
                BOLD,
                RESET,
                fg(t.text),
                BOLD,
                name,
                RESET,
                fg(t.aqua),
                state_lbl,
                RESET,
                fg(t.muted),
                up,
                RESET
            ),
            t.hero_bg,
            ctx.caps,
            false,
        )
    } else {
        render_pill(
            &format!("{}◇ IDLE{}", fg(t.muted), RESET),
            t.pill_bg,
            ctx.caps,
            false,
        )
    };

    let state_pill = if ctx.paused {
        render_pill(
            &format!("{}{}❚❚ PAUSED{}", fg(t.amber), BOLD, RESET),
            t.hero_bg,
            ctx.caps,
            false,
        )
    } else {
        render_pill(
            &format!("{}{}{}", fg(t.muted), t.name, RESET),
            t.pill_bg,
            ctx.caps,
            false,
        )
    };

    let comfy_pill = if st.services.len() > 1 {
        let ready = st.services.iter().filter(|s| s.state == "ready").count();
        let any_busy = st.services.iter().any(|s| s.busy);
        let any_starting = st.services.iter().any(|s| s.state == "starting");
        let (dot, col) = if any_busy || any_starting {
            ("●", t.amber)
        } else if ready > 0 {
            ("●", t.ok)
        } else {
            ("○", t.muted)
        };
        Some(render_pill(
            &format!(
                "{}{}{dot}{} {}SVC {ready}/{}{}",
                fg(col),
                BOLD,
                RESET,
                fg(t.subtext),
                st.services.len(),
                RESET
            ),
            t.pill_bg,
            ctx.caps,
            false,
        ))
    } else if let Some(s) = st.services.first() {
        let short_lbl = if s.kind == "comfy" {
            "COMFY"
        } else {
            s.id.as_str()
        };
        let (dot, col, label) = match s.state.as_str() {
            "ready" if s.busy => (
                "●",
                t.amber,
                format!("{short_lbl} {}+{}q", s.running, s.pending),
            ),
            "ready" => ("●", t.ok, short_lbl.to_owned()),
            "starting" => ("◐", t.amber, format!("{short_lbl}…")),
            _ => ("○", t.muted, format!("{short_lbl} off")),
        };
        Some(render_pill(
            &format!(
                "{}{}{dot}{} {}{label}{}",
                fg(col),
                BOLD,
                RESET,
                fg(t.subtext),
                RESET
            ),
            t.pill_bg,
            ctx.caps,
            false,
        ))
    } else {
        st.comfy.as_ref().map(|c| {
            let (dot, col, label) = match c.state.as_str() {
                "ready" if c.busy => ("●", t.amber, format!("COMFY {}+{}q", c.running, c.pending)),
                "ready" => ("●", t.ok, "COMFY".to_owned()),
                "starting" => ("◐", t.amber, "COMFY…".to_owned()),
                _ => ("○", t.muted, "COMFY off".to_owned()),
            };
            render_pill(
                &format!(
                    "{}{}{dot}{} {}{label}{}",
                    fg(col),
                    BOLD,
                    RESET,
                    fg(t.subtext),
                    RESET
                ),
                t.pill_bg,
                ctx.caps,
                false,
            )
        })
    };

    let mut left = if sys_pill.is_empty() {
        format!("{hero_pill} {cluster_pill}")
    } else {
        format!("{hero_pill} {cluster_pill} {sys_pill}")
    };
    let right = match &comfy_pill {
        Some(cp) => format!("{cp} {status_pill} {state_pill}"),
        None => format!("{status_pill} {state_pill}"),
    };
    let mut gap = cols as isize - visible_len(&left) as isize - visible_len(&right) as isize;
    if gap < 1 && !sys_pill.is_empty() {
        left = format!("{hero_pill} {sys_pill}");
        gap = cols as isize - visible_len(&left) as isize - visible_len(&right) as isize;
    }
    if gap < 1 {
        left = hero_pill;
        gap = (cols as isize - visible_len(&left) as isize - visible_len(&right) as isize).max(1);
    }
    format!("{}{}{}", left, " ".repeat(gap as usize), right)
}

fn node_rdma_badge(node: &NodeView, t: &Theme) -> Option<String> {
    let links = node
        .host
        .as_ref()
        .map(|h| h.rdma_links.as_slice())
        .filter(|l| !l.is_empty())?;
    let active = links
        .iter()
        .filter(|l| crate::sys::is_rdma_link_active(Some(l.active), &l.state))
        .count();
    if active == 0 {
        return Some(format!("{}{}!RDMA DOWN{}", fg(t.crimson), BOLD, RESET));
    }
    if active < links.len() {
        return Some(format!(
            "{}{}!RDMA {active}/{}{}",
            fg(t.coral),
            BOLD,
            links.len(),
            RESET
        ));
    }
    let phys: u64 = links
        .iter()
        .filter_map(|l| l.errors_delta.as_ref())
        .map(crate::sys::RdmaErrorCounters::physical_errors)
        .fold(0u64, u64::saturating_add);
    let cong: u64 = links
        .iter()
        .filter_map(|l| l.errors_delta.as_ref())
        .map(crate::sys::RdmaErrorCounters::congestion_errors)
        .fold(0u64, u64::saturating_add);
    match (phys > 0, cong > 0) {
        (true, true) => Some(format!(
            "{}{}!RDMA ERR({phys})/RETX({cong}){}",
            fg(t.amber),
            BOLD,
            RESET
        )),
        (true, false) => Some(format!("{}{}!RDMA ERR({phys}){}", fg(t.amber), BOLD, RESET)),
        (false, true) => Some(format!("{}RDMA RETX({cong}){}", fg(t.amber), RESET)),
        (false, false) => None,
    }
}

fn node_services_badge(ctx: &RenderCtx<'_>, node_name: &str) -> Option<String> {
    let t = ctx.theme;
    let matched: Vec<_> = ctx
        .state
        .services
        .iter()
        .filter(|s| s.node.eq_ignore_ascii_case(node_name))
        .collect();
    if matched.is_empty() {
        return None;
    }
    let bits: Vec<String> = matched
        .into_iter()
        .take(2)
        .map(|s| {
            let (dot, col) = match s.state.as_str() {
                "ready" if s.busy => ("●", t.amber),
                "ready" => ("●", t.ok),
                "starting" => ("◐", t.amber),
                _ => ("○", t.muted),
            };
            format!(
                "{}{dot}{} {}{}{}",
                fg(col),
                RESET,
                fg(t.subtext),
                s.id,
                RESET
            )
        })
        .collect();
    Some(bits.join(" "))
}

fn render_node_card(
    ctx: &RenderCtx<'_>,
    node: &NodeView,
    gpu: Option<&GpuView>,
    width: usize,
    compact_rows: bool,
    ultra_compact: bool,
) -> Vec<String> {
    let t = ctx.theme;
    let inner_w = width.saturating_sub(4).max(24);
    let bar_w = inner_w.saturating_sub(30).clamp(10, 26);

    if !node.reachable {
        let title = format!(" {}{}✕ {}{} ", fg(t.crimson), BOLD, node.name, RESET);
        let rtag = format!(" {}{}UNREACHABLE{} ", fg(t.crimson), BOLD, RESET);
        let err = node.error.as_deref().unwrap_or("node did not answer");
        return draw_card(
            &title,
            &rtag,
            &[format!(
                "{}{}{}",
                fg(t.coral),
                clip_plain(err, inner_w),
                RESET
            )],
            width,
            t.crimson,
        );
    }

    let Some(g) = gpu else {
        let title = format!(" {}{}{}{} ", fg(t.subtext), BOLD, node.name, RESET);
        return draw_card(
            &title,
            "",
            &[format!("{}◇ no GPUs reported{}", fg(t.muted), RESET)],
            width,
            t.border,
        );
    };

    let util = g.utilization.unwrap_or(0) as f32;
    let util_f = util / 100.0;
    let computing = util >= 10.0;
    let hot_col = if computing {
        sample_gradient(&t.usage, util_f)
    } else {
        t.subtext
    };
    let short = g.short_name();

    let callsign = if computing && !ctx.paused {
        let pulse = 0.5 + 0.5 * ((ctx.now_s * (3.5 + util_f as f64 * 3.5)) as f32).sin();
        let a_ch = if util >= 75.0 { '»' } else { '▸' };
        let a_col = lerp_rgb(hot_col, t.specular, pulse * 0.65);
        let stops: [Rgb; 3] = if util >= 70.0 {
            [t.amber, t.coral, t.crimson]
        } else {
            [t.aqua, t.cyan, t.ok]
        };
        format!(
            "{}{}{} {}{}",
            fg(a_col),
            BOLD,
            a_ch,
            RESET,
            animated_gradient_text(&node.name, &stops, t.specular, ctx.now_s, 0.55, true)
        )
    } else {
        format!("{}{}{}{}", fg(hot_col), BOLD, node.name, RESET)
    };
    let sub = format!(" {}· {short}{}", fg(t.muted), RESET);
    let title = format!(" {callsign}{sub} ");

    let mut rtag_bits = Vec::new();
    if let Some(rdma_bad) = node_rdma_badge(node, t) {
        rtag_bits.push(rdma_bad);
    }
    if let Some(thr) = g.throttle.first() {
        if thr == "PWR-CAP" {
            // Active TDP boost ceiling (amber info) vs thermal/HW fault (coral alert).
            if util >= 5.0 {
                rtag_bits.push(format!("{}{}{thr}{}", fg(t.amber), BOLD, RESET));
            }
        } else {
            rtag_bits.push(format!("{}{}!{thr}{}", fg(t.coral), BOLD, RESET));
        }
    }
    if let Some(ps) = &g.pstate {
        let pc = if ps == "P0" { t.ok } else { t.muted };
        rtag_bits.push(format!("{}{}{ps}{}", fg(pc), BOLD, RESET));
    } else if let Some(grp) = &g.group {
        rtag_bits.push(format!("{}{}{grp}{}", fg(t.aqua), BOLD, RESET));
    }
    let rtag = if rtag_bits.is_empty() {
        String::new()
    } else {
        format!(" {} ", rtag_bits.join(" "))
    };

    let shimmer = if computing && !ctx.paused {
        Some(((ctx.now_s as f32) * (4.0 + util_f * 3.5)).rem_euclid(bar_w as f32 + 5.0))
    } else {
        None
    };

    // Ultra-compact 4-line body for 4+ Spark grids on standard terminal heights (28-41 rows).
    if ultra_compact {
        let mut body = Vec::with_capacity(4);
        let sm_bar = render_gauge(t, util_f, bar_w, shimmer);
        let sm_col = sample_gradient(&t.usage, util_f);
        let temp_part = g
            .temperature
            .map(|tc| format!(" {}{}{tc}°C{}", fg(temp_color(t, tc as f32)), BOLD, RESET))
            .unwrap_or_default();
        body.push(format!(
            "{}{}GPU {} {} {}{}{:>3.0}%{}{temp_part}",
            fg(t.subtext),
            BOLD,
            RESET,
            sm_bar,
            fg(sm_col),
            BOLD,
            util,
            RESET
        ));

        let mem_lbl = if node.memory_kind == "unified" {
            "RAM "
        } else {
            "VRAM"
        };
        if g.memory_total > 0 {
            let used = g.memory_total.saturating_sub(g.memory_free);
            let mf = used as f32 / g.memory_total as f32;
            let vr_bar = render_gauge(t, mf, bar_w, shimmer);
            let vr_col = sample_gradient(&t.usage, mf);
            let (us, ts) = fmt_gib_pair(used, g.memory_total);
            let disk_part = node
                .disk_free
                .map(|d| format!("  {}disk {}{}", fg(t.muted), fmt_bytes_gib(d), RESET))
                .unwrap_or_default();
            body.push(format!(
                "{}{}{mem_lbl}{} {} {}{}{:>3.0}%{} {}{}{}{}/{}{}{}{disk_part}",
                fg(t.subtext),
                BOLD,
                RESET,
                vr_bar,
                fg(vr_col),
                BOLD,
                mf * 100.0,
                RESET,
                fg(vr_col),
                BOLD,
                us,
                RESET,
                fg(t.muted),
                ts,
                RESET
            ));
        } else if let Some(disk) = node.disk_free {
            body.push(format!(
                "{}{}DISK{} {} free",
                fg(t.subtext),
                BOLD,
                RESET,
                fmt_bytes_gib(disk),
            ));
        }

        let wave_w = inner_w.saturating_sub(6).max(10);
        let hist_vec: Vec<f32> = ctx
            .state
            .gpu_util_hist
            .get(&(node.name.clone(), g.index))
            .map(|d| d.iter().copied().collect())
            .unwrap_or_else(|| vec![util]);
        if let Some(wl) = render_waveform(t, &hist_vec, wave_w, 100.0, 1)
            .into_iter()
            .next()
        {
            body.push(format!("{}HIST{} {wl}", fg(t.muted), RESET));
        }

        let mut foot = if let Some(grp) = &g.group {
            format!("{}{}▸ {}{}", fg(t.aqua), BOLD, grp, RESET)
        } else {
            format!("{}◇ idle{}", fg(t.muted), RESET)
        };
        if let Some(host) = &node.host
            && let (Some(rx), Some(tx)) = (host.rdma_rx_bps, host.rdma_tx_bps)
            && (rx >= 1024.0 * 1024.0 || tx >= 1024.0 * 1024.0)
        {
            foot.push_str(&format!(
                " {}· RDMA ↓{} ↑{}{}",
                fg(t.aqua),
                fmt_bps(rx),
                fmt_bps(tx),
                RESET
            ));
        }
        if let Some(svc_tag) = node_services_badge(ctx, &node.name) {
            let cand = format!("{foot} {}·{} {svc_tag}", fg(t.sep), RESET);
            if visible_len(&cand) <= inner_w {
                foot = cand;
            }
        }
        body.push(foot);
        let border = if util >= 85.0 { t.coral } else { t.border };
        return draw_card(&title, &rtag, &body, width, border);
    }

    let mut body = Vec::new();

    // 1. GPU compute utilization (SM%), clock, and GPU temperature
    let temp_str = g.temperature.map(|tc| {
        let col = temp_color(t, tc as f32);
        let hot = if tc >= 83 {
            format!("{}{}!{}", fg(t.crimson), BOLD, RESET)
        } else {
            String::new()
        };
        format!("{}{}{tc}°C{}{}", fg(col), BOLD, RESET, hot)
    });
    let sm_bar = render_gauge(t, util_f, bar_w, shimmer);
    let sm_col = sample_gradient(&t.usage, util_f);
    let sm_clk = match (g.clock_mhz, g.sm_max_mhz) {
        (Some(c), Some(m)) => format!("{c}/{m} MHz"),
        (Some(c), None) => format!("{c} MHz"),
        _ => String::new(),
    };
    let mut gpu_row = format!(
        "{}{}GPU {} {} {}{}{:>3.0}%{}",
        fg(t.subtext),
        BOLD,
        RESET,
        sm_bar,
        fg(sm_col),
        BOLD,
        util,
        RESET,
    );
    if !sm_clk.is_empty() {
        gpu_row.push_str(&format!("  {}{sm_clk}{}", fg(t.muted), RESET));
    }
    if let Some(ts) = &temp_str {
        gpu_row.push_str(&format!("  {ts}"));
    }
    body.push(gpu_row);

    // 2. Per-node CPU utilization on unified-memory GB10 (where NVML memory-BW is unsupported / 0%),
    //    otherwise VRAM memory bandwidth utilization on discrete GPUs.
    let mem_bw = g.memory_utilization.unwrap_or(0) as f32;
    let mem_clk = match (g.mem_clk_mhz, g.mem_max_mhz) {
        (Some(c), Some(m)) => format!("{c}/{m} MHz"),
        (Some(c), None) => format!("{c} MHz"),
        _ => String::new(),
    };
    if node.memory_kind == "unified"
        && mem_bw <= 0.0
        && mem_clk.is_empty()
        && let Some(host) = &node.host
    {
        let cpu = host.cpu_pct.clamp(0.0, 100.0);
        let cpu_f = cpu / 100.0;
        let cpu_bar = render_gauge(t, cpu_f, bar_w, None);
        let cpu_col = sample_gradient(&t.usage, cpu_f);
        let mut cpu_meta = Vec::new();
        if let Some(ct) = host.cpu_temp_c {
            cpu_meta.push(format!(
                "{}{}{:.0}°C{}",
                fg(temp_color(t, ct)),
                BOLD,
                ct,
                RESET
            ));
        }
        let meta_str = if cpu_meta.is_empty() {
            String::new()
        } else {
            format!("  {}", cpu_meta.join("  "))
        };
        body.push(format!(
            "{}{}CPU {} {} {}{}{:>3.0}%{}{meta_str}",
            fg(t.subtext),
            BOLD,
            RESET,
            cpu_bar,
            fg(cpu_col),
            BOLD,
            cpu,
            RESET,
        ));
    } else {
        let mem_bw_f = mem_bw / 100.0;
        let bw_bar = render_gauge(t, mem_bw_f, bar_w, None);
        let bw_col = sample_gradient(&t.usage, mem_bw_f);
        body.push(format!(
            "{}{}BW  {} {} {}{}{:>3.0}%{}  {}{}{}",
            fg(t.subtext),
            BOLD,
            RESET,
            bw_bar,
            fg(bw_col),
            BOLD,
            mem_bw,
            RESET,
            fg(t.muted),
            mem_clk,
            RESET
        ));
    }

    // 3. RAM / VRAM bar (shows unified host RAM cleanly on GB10)
    let mem_lbl = if node.memory_kind == "unified" {
        "RAM "
    } else {
        "VRAM"
    };
    if g.memory_total > 0 {
        let used = g.memory_total.saturating_sub(g.memory_free);
        let mf = used as f32 / g.memory_total as f32;
        let vr_bar = render_gauge(t, mf, bar_w, shimmer);
        let vr_col = sample_gradient(&t.usage, mf);
        let (us, ts) = fmt_gib_pair(used, g.memory_total);
        let mut row = format!(
            "{}{}{mem_lbl}{} {} {}{}{:>3.0}%{}  {}{}{}{}/{}{}{}",
            fg(t.subtext),
            BOLD,
            RESET,
            vr_bar,
            fg(vr_col),
            BOLD,
            mf * 100.0,
            RESET,
            fg(vr_col),
            BOLD,
            us,
            RESET,
            fg(t.muted),
            ts,
            RESET
        );
        let mut extras = Vec::new();
        if let Some(disk) = node.disk_free {
            extras.push(format!("disk {}", fmt_bytes_gib(disk)));
        }
        if let Some(fan) = g.fan_pct {
            extras.push(format!("fan {fan}%"));
        }
        let tx_mb = g.pcie_tx_kbs.unwrap_or(0) as f32 / 1024.0;
        let rx_mb = g.pcie_rx_kbs.unwrap_or(0) as f32 / 1024.0;
        if tx_mb >= 5.0 || rx_mb >= 5.0 {
            extras.push(format!("PCIe ↑{tx_mb:.0} ↓{rx_mb:.0}M"));
        }
        for bit in extras {
            let cand = format!("{row}  {}{bit}{}", fg(t.muted), RESET);
            if visible_len(&cand) <= inner_w {
                row = cand;
            }
        }
        body.push(row);
    } else if let Some(disk) = node.disk_free {
        body.push(format!(
            "{}{}DISK{} {} free",
            fg(t.subtext),
            BOLD,
            RESET,
            fmt_bytes_gib(disk),
        ));
    }

    // 5. Scrolling SM utilization waveform
    let wave_rows = if compact_rows { 1 } else { 2 };
    let wave_w = inner_w.saturating_sub(6).max(10);
    let hist_vec: Vec<f32> = ctx
        .state
        .gpu_util_hist
        .get(&(node.name.clone(), g.index))
        .map(|d| d.iter().copied().collect())
        .unwrap_or_else(|| vec![util]);
    for (ri, wl) in render_waveform(t, &hist_vec, wave_w, 100.0, wave_rows)
        .into_iter()
        .enumerate()
    {
        let lbl = if ri == 0 {
            format!("{}HIST{} ", fg(t.muted), RESET)
        } else {
            "     ".to_owned()
        };
        body.push(format!("{lbl}{wl}"));
    }

    // 6. Optional host I/O strip (RDMA/CX7, NIC, NVMe/disk)
    if let Some(host) = &node.host {
        let mut io_bits = Vec::new();
        if let (Some(rx), Some(tx)) = (host.rdma_rx_bps, host.rdma_tx_bps) {
            let active = rx >= 1024.0 * 1024.0 || tx >= 1024.0 * 1024.0;
            let col = if active { t.aqua } else { t.muted };
            io_bits.push(format!(
                "{}RDMA{} {}↓{} ↑{}{}",
                fg(t.subtext),
                RESET,
                fg(col),
                fmt_bps(rx),
                fmt_bps(tx),
                RESET
            ));
        }
        if let (Some(rx), Some(tx)) = (host.net_rx_bps, host.net_tx_bps) {
            io_bits.push(format!(
                "{}NET{} {}↓{} ↑{}{}",
                fg(t.subtext),
                RESET,
                fg(t.muted),
                fmt_bps(rx),
                fmt_bps(tx),
                RESET
            ));
        }
        if let (Some(r), Some(w)) = (host.disk_read_bps, host.disk_write_bps) {
            let active = r >= 1024.0 * 1024.0 || w >= 1024.0 * 1024.0;
            let col = if active { t.amber } else { t.muted };
            io_bits.push(format!(
                "{}DISK{} {}R:{} W:{}{}",
                fg(t.subtext),
                RESET,
                fg(col),
                fmt_bps(r),
                fmt_bps(w),
                RESET
            ));
        }
        if !io_bits.is_empty() && !compact_rows {
            let sep = format!(" {}·{} ", fg(t.sep), RESET);
            let mut row = format!("{}{}I/O {} ", fg(t.subtext), BOLD, RESET);
            let mut added = 0usize;
            for bit in io_bits {
                let cand = if added == 0 {
                    format!("{row}{bit}")
                } else {
                    format!("{row}{sep}{bit}")
                };
                if visible_len(&cand) <= inner_w {
                    row = cand;
                    added += 1;
                }
            }
            if added > 0 {
                body.push(row);
            }
        }
    }

    // 7. Holding group / NVML processes / host CPU footer
    let mut proc_line = if !g.procs.is_empty() {
        g.procs
            .iter()
            .take(2)
            .map(|p| {
                let is_flare = p.name.to_ascii_lowercase().contains("flare");
                let pcol = if is_flare { t.aqua } else { t.text };
                format!(
                    "{}{}▸ {}{} {}({}) {}{}",
                    fg(pcol),
                    BOLD,
                    p.name,
                    RESET,
                    fg(t.muted),
                    p.pid,
                    fmt_bytes_gib(p.used_bytes),
                    RESET
                )
            })
            .collect::<Vec<_>>()
            .join("  ")
    } else if let Some(grp) = &g.group {
        format!(
            "{}{}▸ {}{} {}holding GPU{}{}",
            fg(t.aqua),
            BOLD,
            grp,
            RESET,
            fg(t.muted),
            if let Some(host) = &node.host {
                format!(" · cpu {:.0}%", host.cpu_pct)
            } else {
                String::new()
            },
            RESET
        )
    } else {
        format!("{}◇ idle — GPU available{}", fg(t.muted), RESET)
    };
    if let Some(svc_tag) = node_services_badge(ctx, &node.name) {
        let cand = format!("{proc_line}  {}·{} {svc_tag}", fg(t.sep), RESET);
        if visible_len(&cand) <= inner_w {
            proc_line = cand;
        }
    }
    body.push(proc_line);

    let bcol = if computing {
        let breathe = 0.40 + 0.30 * ((ctx.now_s * 3.6) as f32).sin().abs();
        lerp_rgb(t.border, hot_col, breathe)
    } else {
        t.border
    };
    draw_card(&title, &rtag, &body, width, bcol)
}

fn render_flare_panel(ctx: &RenderCtx<'_>, width: usize, max_rows: usize) -> Vec<String> {
    let t = ctx.theme;
    let st = ctx.state;
    let inner_w = width.saturating_sub(4).max(30);

    let Some((group_name, grp)) = st.featured_group() else {
        let mut body = Vec::new();
        if let Some(op) = st.operation.as_ref().filter(|o| o.state == "running") {
            body.push(format!(
                "{}{}▸ {} {}{} — phase: {}{}{}  {}[x] cancel  [l] logs{}",
                fg(t.amber),
                BOLD,
                op.kind,
                op.group,
                RESET,
                fg(t.aqua),
                op.phase,
                RESET,
                fg(t.muted),
                RESET
            ));
            let skip = op.log.len().saturating_sub(3);
            for ln in op.log.iter().skip(skip) {
                body.push(format!(
                    "  {}{}{}",
                    fg(t.muted),
                    clip_plain(ln, inner_w.saturating_sub(2)),
                    RESET
                ));
            }
        } else {
            let saved_names: Vec<&str> = st.saved_groups.iter().map(|g| g.name.as_str()).collect();
            let list = if saved_names.is_empty() {
                "no saved groups loaded yet".to_owned()
            } else {
                format!("saved groups: {}", saved_names.join(" · "))
            };
            body.push(format!(
                "{}No model group is currently serving on this cluster.{}",
                fg(t.subtext),
                RESET
            ));
            body.push(format!(
                "{}{list} — press {}[m]{} to start a model{}",
                fg(t.muted),
                fg(t.aqua),
                fg(t.muted),
                RESET
            ));
            if let Some(crash) = &st.last_crash {
                let detail = if crash.likely_oom {
                    "OOM (exit 137)".to_owned()
                } else if let Some(reason) = &crash.reason {
                    reason.clone()
                } else {
                    crash
                        .exit
                        .map(|c| format!("exit {c}"))
                        .unwrap_or_else(|| "unexpected exit".to_owned())
                };
                body.push(format!(
                    "{}{}⚠ last crash:{} {} ({detail}){}",
                    fg(t.crimson),
                    BOLD,
                    RESET,
                    crash.group,
                    RESET
                ));
            }
        }
        return draw_card(
            &format!(" {}◇ FLARE ENGINE{} ", fg(t.muted), RESET),
            "",
            &body,
            width,
            t.border,
        );
    };

    render_active_flare_card(ctx, group_name, grp, width, max_rows, inner_w)
}

fn render_active_flare_card(
    ctx: &RenderCtx<'_>,
    group_name: &str,
    grp: &LiveGroupView,
    width: usize,
    max_rows: usize,
    inner_w: usize,
) -> Vec<String> {
    let t = ctx.theme;
    let latest = grp.latest.as_ref();
    let detail = grp.detail.as_ref();

    let model_id = detail
        .map(|d| d.model.id.as_str())
        .filter(|s| !s.is_empty())
        .or(grp.model.as_deref())
        .unwrap_or(group_name);

    let dec_val = latest.map(|p| p.generation_tps).unwrap_or(0.0);
    let pre_val = latest.map(|p| p.prefill_tps).unwrap_or(0.0);
    let active_reqs = latest.map(|p| p.active).unwrap_or(0);
    let is_busy = active_reqs > 0 || dec_val > 1.0 || pre_val > 1.0;

    let pulse = 0.5 + 0.5 * ((ctx.now_s * 4.5) as f32).sin();
    let dot_col = if !grp.serving {
        t.amber
    } else if is_busy {
        lerp_rgb(t.aqua, t.specular, pulse * 0.6)
    } else {
        t.ok
    };
    let clipped_model = clip_plain(model_id, inner_w.saturating_sub(44).max(16));
    let model_text = if is_busy && !ctx.paused {
        animated_gradient_text(&clipped_model, &t.brand, t.specular, ctx.now_s, 0.45, true)
    } else {
        gradient_text(&clipped_model, &t.brand, true)
    };
    let arrows = if is_busy && !ctx.paused {
        format!(" {}", render_arrow_stream(t, t.aqua, ctx.now_s, 3))
    } else {
        String::new()
    };
    let is_pure_diffusion = detail.is_some_and(|d| d.model.is_pure_diffusion());
    let is_omni = detail.is_some_and(|d| d.model.is_omni());
    let modality_badge = if is_pure_diffusion {
        format!(" {}[DIFFUSION]{}", fg(t.violet), RESET)
    } else if is_omni {
        format!(" {}[OMNI]{}", fg(t.aqua), RESET)
    } else {
        String::new()
    };

    let active_groups = ctx.state.active_groups();
    let multi_badge = if active_groups.len() > 1 {
        let idx = ctx
            .state
            .selected_group
            .as_deref()
            .and_then(|sel| active_groups.iter().position(|(n, _)| *n == sel))
            .unwrap_or(0)
            + 1;
        format!(
            " {}[{}/{} Tab]{}",
            fg(t.subtext),
            idx,
            active_groups.len(),
            RESET
        )
    } else {
        String::new()
    };
    let title = format!(
        " {}{}✦{} {}{}{}{} ",
        fg(dot_col),
        BOLD,
        RESET,
        model_text,
        modality_badge,
        arrows,
        multi_badge
    );

    let mut meta = Vec::new();
    if let Some(d) = detail {
        if let Some(res) = d.model.default_resolution.as_deref() {
            meta.push(res.to_owned());
        }
        if !is_pure_diffusion && let Some(ctx_len) = d.model.max_model_len {
            meta.push(format!("ctx {}", fmt_compact_int(ctx_len as f64)));
        }
        if !is_pure_diffusion && let Some(chunk) = d.model.prefill_chunk_size {
            meta.push(format!("chunk {}", fmt_compact_int(chunk as f64)));
        }
    }
    if let Some(url) = ctx.state.group_urls.get(group_name) {
        meta.push(url.trim_start_matches("http://").to_owned());
    }
    if !grp.ranks.is_empty() {
        let ranks: Vec<String> = grp
            .ranks
            .iter()
            .map(|r| format!("r{}:{}", r.rank, r.node))
            .collect();
        meta.push(ranks.join(" "));
    }
    let rtag = format!(" {}{}{} ", fg(t.muted), meta.join(" · "), RESET);

    let mut body = Vec::new();

    if !grp.serving {
        body.push(format!(
            "{}{}◐ loading {group_name}{} {}({}) — press {}[l]{} logs  {}[x]{} cancel{}",
            fg(t.amber),
            BOLD,
            RESET,
            fg(t.muted),
            grp.launch,
            fg(t.aqua),
            fg(t.muted),
            fg(t.aqua),
            fg(t.muted),
            RESET
        ));
        if let Some(op) = ctx
            .state
            .operation
            .as_ref()
            .filter(|o| o.state == "running")
        {
            let skip = op.log.len().saturating_sub(3);
            for ln in op.log.iter().skip(skip) {
                body.push(format!(
                    "  {}{}{}",
                    fg(t.muted),
                    clip_plain(ln, inner_w.saturating_sub(2)),
                    RESET
                ));
            }
        }
        return draw_card(&title, &rtag, &body, width, t.amber);
    }

    // 1. KPI pills
    let dec_col = if dec_val > 1.0 { t.aqua } else { t.muted };
    let per_req = if active_reqs > 0 && dec_val > 0.0 {
        format!(" ({:.1}/req)", dec_val / active_reqs as f64)
    } else {
        String::new()
    };
    let dec_tail = if let Some(pk) = grp.peaks.generation_tps {
        format!(" · pk {}", fmt_num(pk.value))
    } else if let Some(d) = detail {
        format!(" · 1m {}", fmt_num(d.tps_1m))
    } else {
        String::new()
    };
    let p_dec = render_pill(
        &format!(
            "{}DEC{} {}{}{} tok/s{}{}{per_req}{dec_tail}{}",
            fg(t.subtext),
            RESET,
            fg(dec_col),
            BOLD,
            fmt_num(dec_val),
            RESET,
            fg(t.muted),
            RESET,
        ),
        if is_busy { t.hero_bg } else { t.pill_bg },
        ctx.caps,
        false,
    );

    let pre_col = if pre_val > 10.0 { t.amber } else { t.subtext };
    let pre_tail = grp
        .peaks
        .prefill_tps
        .map(|pk| format!(" pk {}", fmt_num(pk.value)))
        .unwrap_or_default();
    let p_pre = render_pill(
        &format!(
            "{}PRE{} {}{}{} tok/s{}{}{pre_tail}{}",
            fg(t.subtext),
            RESET,
            fg(pre_col),
            BOLD,
            fmt_num(pre_val),
            RESET,
            fg(t.muted),
            RESET,
        ),
        t.pill_bg,
        ctx.caps,
        false,
    );

    let verify_sps = latest.map(|p| p.verify_per_second).unwrap_or(0.0);
    let step_txt = match (detail.and_then(|d| d.step_ms), verify_sps > 0.05) {
        (Some(ms), true) => format!("{ms:.1}ms ({}/s)", fmt_num(verify_sps)),
        (Some(ms), false) => format!("{ms:.1}ms"),
        (None, true) => format!("{}/s", fmt_num(verify_sps)),
        (None, false) => "--".to_owned(),
    };
    let ttft_txt = match latest.and_then(|p| p.first_response_median_seconds) {
        Some(s) if s < 1.0 => format!("{:.0}ms", s * 1000.0),
        Some(s) => format!("{s:.2}s"),
        None => "--".to_owned(),
    };
    let p_lat = render_pill(
        &format!(
            "{}STEP{} {}{}{}{} {}·{} {}TTFT{} {}{}{}{}",
            fg(t.subtext),
            RESET,
            fg(t.text),
            BOLD,
            step_txt,
            RESET,
            fg(t.sep),
            RESET,
            fg(t.subtext),
            RESET,
            fg(t.ok),
            BOLD,
            ttft_txt,
            RESET
        ),
        t.pill_bg,
        ctx.caps,
        false,
    );

    let max_conc = detail.and_then(|d| d.max_concurrency);
    let pending = latest.map(|p| p.pending).unwrap_or(0);
    let completed = latest.map(|p| p.completed).unwrap_or(0);
    let failed = latest.map(|p| p.failed).unwrap_or(0);
    let conc_col = if active_reqs > 0 {
        let f = max_conc
            .filter(|&m| m > 0)
            .map(|m| active_reqs as f32 / m as f32)
            .unwrap_or(0.5);
        sample_gradient(&t.usage, f)
    } else {
        t.muted
    };
    let conc_txt = match max_conc {
        Some(m) => format!("{active_reqs}/{m}"),
        None => format!("{active_reqs}"),
    };
    let pend = if pending > 0 {
        format!(" {}+{pending}q{}", fg(t.amber), RESET)
    } else {
        String::new()
    };
    let p_req = render_pill(
        &format!(
            "{}REQ{} {}{}{conc_txt}{}{} {}✓{completed} ✕{failed}{}",
            fg(t.subtext),
            RESET,
            fg(conc_col),
            BOLD,
            RESET,
            pend,
            fg(t.muted),
            RESET
        ),
        t.pill_bg,
        ctx.caps,
        false,
    );

    if is_pure_diffusion {
        let diff = detail.and_then(|d| d.diffusion.as_ref());
        let gen_total = diff.map_or(0, |df| df.images_generations_total);
        let edit_total = diff.map_or(0, |df| df.images_edits_total);
        let p_img = render_pill(
            &format!(
                "{}IMG{} {}{}{gen_total}{} gen {}·{} {}{}{edit_total}{} edit",
                fg(t.subtext),
                RESET,
                fg(t.violet),
                BOLD,
                RESET,
                fg(t.sep),
                RESET,
                fg(t.aqua),
                BOLD,
                RESET,
            ),
            if is_busy { t.hero_bg } else { t.pill_bg },
            ctx.caps,
            false,
        );
        let kpi_row = format!("{p_img} {p_lat} {p_req}");
        if visible_len(&kpi_row) <= inner_w {
            body.push(kpi_row);
        } else {
            body.push(format!("{p_img} {p_req}"));
            body.push(p_lat);
        }
    } else {
        let kpi_row = format!("{p_dec} {p_pre} {p_lat} {p_req}");
        if visible_len(&kpi_row) <= inner_w {
            body.push(kpi_row);
        } else {
            body.push(format!("{p_dec} {p_pre}"));
            body.push(format!("{p_lat} {p_req}"));
        }

        // 2. Live decode tok/s waveform
        let dec_hist: Vec<f32> = ctx
            .state
            .decode_hist
            .get(group_name)
            .map(|d| d.iter().map(|&v| v as f32).collect())
            .unwrap_or_default();
        let peak_obs = grp
            .peaks
            .generation_tps
            .map(|p| p.value as f32)
            .unwrap_or(0.0)
            .max(dec_hist.iter().copied().fold(dec_val as f32, f32::max));
        let scale = peak_obs.max(50.0);
        let wf_rows = if max_rows >= 11 { 2 } else { 1 };
        let wf_w = inner_w.saturating_sub(20).max(14);
        let wave_data = if dec_hist.is_empty() {
            vec![dec_val as f32]
        } else {
            dec_hist
        };
        for (ri, wl) in render_waveform(t, &wave_data, wf_w, scale, wf_rows)
            .into_iter()
            .enumerate()
        {
            let lbl = if ri == 0 {
                format!(
                    "{}{}TOK/S{} {}pk {:>6}{} ",
                    fg(t.subtext),
                    BOLD,
                    RESET,
                    fg(t.muted),
                    fmt_num(peak_obs as f64),
                    RESET
                )
            } else {
                format!(
                    "{}REUSE {:>7}/s{} ",
                    fg(t.muted),
                    fmt_num(latest.map(|p| p.reused_tps).unwrap_or(0.0)),
                    RESET
                )
            };
            body.push(format!("{lbl}{wl}"));
        }
    }

    // 3. Stacked KV cache bar (suppressed for zero-KV pure-diffusion cores)
    if !is_pure_diffusion
        && let Some(p) = latest
        && p.kv_total_tokens > 0
    {
        let total = p.kv_total_tokens as f64;
        let cached = p.kv_cached_tokens as f64;
        let active = p
            .kv_total_tokens
            .saturating_sub(p.kv_free_tokens)
            .saturating_sub(p.kv_cached_tokens) as f64;
        let a_f = (active / total) as f32;
        let c_f = (cached / total) as f32;
        let kv_bar_w = inner_w.saturating_sub(56).clamp(12, 32);
        let kv_bar = render_stacked_kv_bar(t, a_f, c_f, kv_bar_w);
        let hit_tail = if let Some(d) = detail {
            let hit_s = d
                .cache_hit_rate
                .map(|r| format!("{:.1}%", r * 100.0))
                .unwrap_or_else(|| "--".to_owned());
            let hit_col = if d.cache_hit_rate.unwrap_or(0.0) >= 0.5 {
                t.ok
            } else {
                t.subtext
            };
            format!(
                " · hit {}{}{hit_s}{} {}({} ckpt){}",
                fg(hit_col),
                BOLD,
                RESET,
                fg(t.muted),
                d.checkpoints,
                RESET
            )
        } else {
            String::new()
        };
        let mut kv_row = format!(
            "{}{}KV   {} {} {}{}█{}{} {}{}▓{}{}/{}{}{}{hit_tail}",
            fg(t.subtext),
            BOLD,
            RESET,
            kv_bar,
            fg(t.amber),
            BOLD,
            fmt_compact_int(active),
            RESET,
            fg(t.ok),
            BOLD,
            fmt_compact_int(cached),
            RESET,
            fg(t.muted),
            fmt_compact_int(total),
            RESET
        );
        // Optional lossless KV-cache codec badge (only when enabled in Flare).
        if let Some(codec) = detail.and_then(|d| d.kv_codec.as_ref()) {
            let tag = match codec.placement.as_str() {
                "gpu" => "rANS",
                "cpu" => "Zstd",
                other => other,
            };
            let ratio = codec
                .compression_ratio
                .map(|r| format!(" {r:.2}x"))
                .unwrap_or_default();
            let err_mark = if codec.verification_failures > 0 || codec.failed_windows > 0 {
                format!("{}{}!{}", fg(t.crimson), BOLD, RESET)
            } else {
                String::new()
            };
            let cand = format!(
                "{kv_row}  {}· {}{}{tag}{ratio}{}{err_mark}",
                fg(t.sep),
                fg(t.violet),
                BOLD,
                RESET
            );
            if visible_len(&cand) <= inner_w {
                kv_row = cand;
            }
        }
        // Highlight the tightest node's free memory across this group's ranks (Flare sizes KV from
        // the tightest rank in the group).
        let rank_nodes: Vec<&str> = grp.ranks.iter().map(|r| r.node.as_str()).collect();
        let relevant_min = ctx
            .state
            .nodes
            .iter()
            .filter(|n| {
                n.reachable && (rank_nodes.is_empty() || rank_nodes.contains(&n.name.as_str()))
            })
            .filter_map(|n| n.memory_free.map(|f| (n.name.as_str(), f)))
            .min_by_key(|&(_, f)| f);
        let relevant_count = ctx
            .state
            .nodes
            .iter()
            .filter(|n| {
                n.reachable && (rank_nodes.is_empty() || rank_nodes.contains(&n.name.as_str()))
            })
            .count();
        if relevant_count >= 2
            && let Some((min_name, min_free)) = relevant_min
        {
            let warn_col = if min_free < (8u64 << 30) {
                t.coral
            } else {
                t.muted
            };
            let cand = format!(
                "{kv_row}  {}· min free {}{}{} @ {min_name}{}",
                fg(t.sep),
                fg(warn_col),
                fmt_bytes_gib(min_free),
                fg(t.muted),
                RESET
            );
            if visible_len(&cand) <= inner_w {
                kv_row = cand;
            }
        }
        body.push(kv_row);
    }

    // 3b. Diffusion / Omni capability & graph launch row (`#952`)
    if let Some(d) = detail
        && (d.model.produces_image() || d.diffusion.is_some())
    {
        let tag = if is_pure_diffusion { "DIFF" } else { "OMNI" };
        let tag_col = if is_pure_diffusion { t.violet } else { t.aqua };
        let mut row = format!("{}{}{tag:<4}{} ", fg(t.subtext), BOLD, RESET,);
        let sep = format!(" {}·{} ", fg(t.sep), RESET);
        let mut parts: Vec<String> = Vec::new();
        if let Some(mod_str) = d.model.modality.as_deref() {
            parts.push(format!("{}{}{mod_str}{}", fg(tag_col), BOLD, RESET));
        }
        if !d.model.resolutions.is_empty() {
            let shown: Vec<&str> = d
                .model
                .resolutions
                .iter()
                .take(3)
                .map(String::as_str)
                .collect();
            let extra = if d.model.resolutions.len() > 3 {
                format!(" +{}", d.model.resolutions.len() - 3)
            } else {
                String::new()
            };
            parts.push(format!("{}{}{extra}{}", fg(t.text), shown.join(","), RESET));
        }
        if d.model.image_editing {
            parts.push(format!("{}{}edit{}", fg(t.ok), BOLD, RESET));
        }
        if let Some(steps) = &d.model.steps {
            parts.push(format!(
                "{}steps {} ({}-{}){}",
                fg(t.muted),
                steps.default,
                steps.min,
                steps.max,
                RESET
            ));
        }
        if let Some(df) = &d.diffusion {
            if !is_pure_diffusion && (df.images_generations_total > 0 || df.images_edits_total > 0)
            {
                parts.push(format!(
                    "{}img gen:{} edit:{}{}",
                    fg(t.aqua),
                    df.images_generations_total,
                    df.images_edits_total,
                    RESET
                ));
            }
            if df.encode_launches > 0 || df.denoise_launches > 0 || df.decode_launches > 0 {
                parts.push(format!(
                    "{}graphs enc:{} den:{} dec:{}{}",
                    fg(t.muted),
                    fmt_compact_int(df.encode_launches as f64),
                    fmt_compact_int(df.denoise_launches as f64),
                    fmt_compact_int(df.decode_launches as f64),
                    RESET
                ));
            }
        }
        let mut first = true;
        for bit in parts {
            let cand = if first {
                format!("{row}{bit}")
            } else {
                format!("{row}{sep}{bit}")
            };
            if first || visible_len(&cand) <= inner_w {
                row = cand;
                first = false;
            }
        }
        body.push(row);
    }

    // 4. Optional DRAM/NVMe host cache row (from Prometheus detail)
    if let Some(d) = detail
        && (d.host_cache_mem_bytes > 0
            || d.host_cache_disk_bytes > 0
            || d.host_cache_in_bps > 0.0
            || d.host_cache_out_bps > 0.0)
    {
        let in_mb = d.host_cache_in_bps / (1024.0 * 1024.0);
        let out_mb = d.host_cache_out_bps / (1024.0 * 1024.0);
        body.push(format!(
            "{}{}HOST {} {}DRAM {}{} · {}NVMe {}{} · {}↓{in_mb:.0} MB/s ↑{out_mb:.0} MB/s{}",
            fg(t.subtext),
            BOLD,
            RESET,
            fg(t.aqua),
            fmt_bytes_gib(d.host_cache_mem_bytes),
            RESET,
            fg(t.blue),
            fmt_bytes_gib(d.host_cache_disk_bytes),
            RESET,
            fg(t.muted),
            RESET
        ));
    }

    // 4b. Dynamic Engram / PLE embedding table telemetry (only shown for models with Engram/PLE tables)
    if let Some(eg) = detail.and_then(|d| d.engram.as_ref()) {
        let mode_lbl = match (eg.storage.as_str(), eg.resident_scales) {
            ("disk", true) => "DISK+SCALES",
            ("disk", false) => "DISK",
            _ => "RAM",
        };
        let mode_col = if eg.storage == "disk" { t.amber } else { t.ok };
        let mut row = format!(
            "{}{}ENGR {} {}{}{mode_lbl}{}",
            fg(t.subtext),
            BOLD,
            RESET,
            fg(mode_col),
            BOLD,
            RESET
        );
        let sep = format!(" {}·{} ", fg(t.sep), RESET);
        let mut parts: Vec<String> = Vec::new();
        if eg.storage == "disk" {
            let hit = eg.row_cache_live_hit_rate.or(eg.row_cache_hit_rate);
            if let Some(hr) = hit {
                let hc = if hr >= 0.65 {
                    t.ok
                } else if hr >= 0.40 {
                    t.amber
                } else {
                    t.coral
                };
                let fill = if eg.row_cache_capacity_rows > 0 {
                    let f = eg.row_cache_resident_rows as f32 / eg.row_cache_capacity_rows as f32;
                    format!("{} ", render_gauge(t, f, 8, None))
                } else {
                    String::new()
                };
                parts.push(format!(
                    "{fill}{}{}{:.1}%{} {}hit{}",
                    fg(hc),
                    BOLD,
                    hr * 100.0,
                    RESET,
                    fg(t.muted),
                    RESET
                ));
            }
            if let Some(ms) = eg.avg_gather_ms {
                let g_rate = if eg.gathers_per_sec >= 0.5 {
                    format!(" ({}/s)", fmt_num(eg.gathers_per_sec))
                } else {
                    String::new()
                };
                parts.push(format!(
                    "{}{}{ms:.2}ms/g{}{}{g_rate}{}",
                    fg(t.text),
                    BOLD,
                    RESET,
                    fg(t.muted),
                    RESET
                ));
            }
            if eg.disk_read_bps > 0.0 || eg.disk_read_iops > 0.0 {
                let wait = eg
                    .disk_wait_ms
                    .map(|w| format!(" w:{w:.2}ms"))
                    .unwrap_or_default();
                parts.push(format!(
                    "{}NVMe {}/s{} {}({:.0} IOPS{wait}){}",
                    fg(t.aqua),
                    fmt_bps(eg.disk_read_bps),
                    RESET,
                    fg(t.muted),
                    eg.disk_read_iops,
                    RESET
                ));
            }
            if eg.row_cache_bytes > 0 || eg.resident_scale_bytes > 0 {
                let mem = if eg.resident_scale_bytes > 0 {
                    format!(
                        "{}+{} sc",
                        fmt_bytes_gib(eg.row_cache_bytes),
                        fmt_bytes_gib(eg.resident_scale_bytes)
                    )
                } else {
                    fmt_bytes_gib(eg.row_cache_bytes)
                };
                parts.push(format!("{}cache {mem}{}", fg(t.muted), RESET));
            }
            if eg.prefetch_rows_loaded_total > 0 || eg.prefetch_errors_total > 0 {
                let err_s = if eg.prefetch_errors_total > 0 {
                    format!(
                        " {}{}err:{}{}",
                        fg(t.crimson),
                        BOLD,
                        eg.prefetch_errors_total,
                        RESET
                    )
                } else {
                    String::new()
                };
                parts.push(format!(
                    "{}pre {}/s{}{err_s}",
                    fg(t.muted),
                    fmt_num(eg.prefetch_rows_per_sec),
                    RESET
                ));
            }
        } else {
            if let Some(ms) = eg.avg_gather_ms {
                parts.push(format!("{}{}{ms:.2}ms/g{}", fg(t.text), BOLD, RESET));
            }
            parts.push(format!(
                "{}{}/s ({} gathers){}",
                fg(t.muted),
                fmt_num(eg.gathers_per_sec),
                fmt_compact_int(eg.gathers_total as f64),
                RESET
            ));
        }
        for bit in parts {
            let cand = format!("{row}{sep}{bit}");
            if visible_len(&cand) <= inner_w {
                row = cand;
            }
        }
        body.push(row);
    }

    // 5. MTP speculative decoding & CUDA graphs (rich Prometheus detail, fallback to Orbit rates)
    if let Some(d) = detail
        && (d.draft_rounds > 0 || !d.mtp_depths.is_empty())
    {
        let tps_s = d
            .mean_toks_per_step
            .map(|v| format!("{v:.2} tok/step"))
            .unwrap_or_else(|| "--".to_owned());
        let acc_s = d
            .mtp_accept_rate
            .map(|v| format!("{:.1}% accept", v * 100.0))
            .unwrap_or_else(|| "--".to_owned());
        let g_str = if d.graphs.is_empty() {
            String::new()
        } else {
            let bits: Vec<String> = d
                .graphs
                .iter()
                .take(4)
                .map(|(k, v)| format!("{k}:{}", fmt_compact_int(*v as f64)))
                .collect();
            format!("  {}graphs {}{}", fg(t.muted), bits.join(" · "), RESET)
        };
        body.push(format!(
            "{}{}MTP  {} {}{}{tps_s}{} {}·{} {}{}{acc_s}{} {}({} rounds){}{g_str}",
            fg(t.subtext),
            BOLD,
            RESET,
            fg(t.violet),
            BOLD,
            RESET,
            fg(t.sep),
            RESET,
            fg(t.ok),
            BOLD,
            RESET,
            fg(t.muted),
            fmt_compact_int(d.draft_rounds as f64),
            RESET
        ));
        if !d.mtp_depths.is_empty() {
            let cells: Vec<String> = d
                .mtp_depths
                .iter()
                .map(|dp| {
                    let col = if dp.rate >= 0.55 {
                        t.ok
                    } else if dp.rate >= 0.35 {
                        t.aqua
                    } else if dp.rate >= 0.20 {
                        t.amber
                    } else {
                        t.muted
                    };
                    let idx = ((dp.rate * 7.0).round() as usize).min(7);
                    let live = if dp.live {
                        format!("{}·{}", fg(t.specular), RESET)
                    } else {
                        String::new()
                    };
                    format!(
                        "{}d{}{}{}{}{}{}{}{}{:>2}%{}{live}",
                        fg(t.muted),
                        dp.depth,
                        RESET,
                        bg(t.track_bg),
                        fg(col),
                        SPARKS[idx],
                        RESET,
                        fg(col),
                        BOLD,
                        (dp.rate * 100.0).round() as u32,
                        RESET
                    )
                })
                .collect();
            body.push(format!(
                "{}DEPTH{} {}",
                fg(t.muted),
                RESET,
                cells.join("  ")
            ));
        }
    } else if let Some(p) = latest
        && (p.acceptance.is_some() || p.depth.is_some())
    {
        let acc = p
            .acceptance
            .map(|v| format!("{v:.2} acc/rnd"))
            .unwrap_or_else(|| "--".to_owned());
        let depth = p
            .depth
            .map(|v| format!("{v:.2} depth"))
            .unwrap_or_else(|| "--".to_owned());
        body.push(format!(
            "{}{}MTP  {} {}{}{acc}{} {}·{} {}{}{depth}{}",
            fg(t.subtext),
            BOLD,
            RESET,
            fg(t.ok),
            BOLD,
            RESET,
            fg(t.sep),
            RESET,
            fg(t.violet),
            BOLD,
            RESET
        ));
    }

    if let Some(op) = ctx
        .state
        .operation
        .as_ref()
        .filter(|o| o.state == "running")
    {
        body.push(format!(
            "{}{}▸ {} {}{} ({}) — {}[x] cancel  [l] logs{}",
            fg(t.amber),
            BOLD,
            op.kind,
            op.group,
            RESET,
            op.phase,
            fg(t.muted),
            RESET
        ));
        let skip = op.log.len().saturating_sub(2);
        for ln in op.log.iter().skip(skip) {
            body.push(format!(
                "  {}{}{}",
                fg(t.muted),
                clip_plain(ln, inner_w.saturating_sub(2)),
                RESET
            ));
        }
    }

    let bcol = if is_busy {
        let breathe = 0.35 + 0.28 * ((ctx.now_s * 3.2) as f32).sin().abs();
        lerp_rgb(t.border, t.aqua, breathe)
    } else {
        t.border
    };
    draw_card(&title, &rtag, &body, width, bcol)
}

fn render_modal(ctx: &RenderCtx<'_>, modal: &Modal, cols: usize, rows: usize) -> Vec<String> {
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
fn render_logs_card(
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

fn wrap_plain(text: &str, width: usize) -> Vec<String> {
    let width = width.max(4);
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut cur_w = 0usize;
    for word in text.split_whitespace() {
        let word_w = visible_len(word);
        if !cur.is_empty() && cur_w + 1 + word_w > width {
            out.push(std::mem::take(&mut cur));
            cur_w = 0;
        }
        if word_w > width {
            if !cur.is_empty() {
                out.push(std::mem::take(&mut cur));
                cur_w = 0;
            }
            for ch in word.chars() {
                let cw = visible_len(&ch.to_string());
                if cur_w + cw > width && !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                    cur_w = 0;
                }
                cur.push(ch);
                cur_w += cw;
            }
            continue;
        }
        if !cur.is_empty() {
            cur.push(' ');
            cur_w += 1;
        }
        cur.push_str(word);
        cur_w += word_w;
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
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
