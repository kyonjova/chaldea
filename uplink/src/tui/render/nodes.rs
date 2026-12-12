use super::*;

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

pub(super) fn render_node_card(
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
