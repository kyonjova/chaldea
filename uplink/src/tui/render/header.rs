use super::*;

pub(super) fn render_header(ctx: &RenderCtx<'_>, cols: usize) -> String {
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
