use super::*;

fn short_svc_label(svc: &crate::services::ServiceStatus, node: &str) -> String {
    let suffix = format!("-{node}");
    if let Some(stripped) = svc.id.strip_suffix(&suffix)
        && !stripped.is_empty()
    {
        return stripped.to_owned();
    }
    svc.id.clone()
}

fn service_dot(t: &Theme, s: &crate::services::ServiceStatus) -> (&'static str, Rgb) {
    match s.state.as_str() {
        "ready" if s.busy => ("●", t.amber),
        "ready" => ("●", t.ok),
        "starting" => ("◐", t.amber),
        _ => ("○", t.muted),
    }
}

fn push_services_columns(
    t: &Theme,
    groups: &[(String, Vec<&crate::services::ServiceStatus>)],
    active_tab: usize,
    clamped_sel: usize,
    inner: usize,
    max_visible: usize,
    body: &mut Vec<String>,
) {
    let sep_w = 3usize; // " │ "
    let col_count = groups.len();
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
                let (dot, dot_col) = service_dot(t, s);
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
}

fn push_services_list(
    t: &Theme,
    groups: &[(String, Vec<&crate::services::ServiceStatus>)],
    active_tab: usize,
    clamped_sel: usize,
    inner: usize,
    max_visible: usize,
    body: &mut Vec<String>,
) {
    let mut tabs = Vec::with_capacity(groups.len());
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
            let (dot, dot_col) = service_dot(t, s);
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

pub(super) fn render_services_modal(
    ctx: &RenderCtx<'_>,
    node_tab: usize,
    selected: usize,
    cols: usize,
    rows: usize,
) -> Vec<String> {
    let t = ctx.theme;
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
        let active_tab = node_tab.min(groups.len().saturating_sub(1));
        let active_col = &groups[active_tab].1;
        let clamped_sel = if active_col.is_empty() {
            0
        } else {
            selected.min(active_col.len() - 1)
        };
        let selected_svc = active_col.get(clamped_sel).copied();

        let sep_w = 3usize;
        let col_count = groups.len();
        let can_columns =
            (2..=4).contains(&col_count) && inner >= col_count * 18 + (col_count - 1) * sep_w;

        if can_columns {
            push_services_columns(
                t,
                &groups,
                active_tab,
                clamped_sel,
                inner,
                max_visible,
                &mut body,
            );
        } else {
            push_services_list(
                t,
                &groups,
                active_tab,
                clamped_sel,
                inner,
                max_visible,
                &mut body,
            );
        }

        // Selected service detail strip (full id, driver, url, queue/models)
        body.push(format!("{}{}{}", fg(t.border), "─".repeat(inner), RESET));
        if let Some(s) = selected_svc {
            let mut parts = vec![
                format!("{}{}{}", fg(t.text), s.id, RESET),
                format!("{}{}/{}{}", fg(t.muted), s.kind, s.driver, RESET),
                format!("{}{}{}", fg(t.subtext), s.url, RESET),
            ];
            if !s.stop_on_quiet_hours {
                parts.push(format!("{}[quiet-exempt]{}", fg(t.amber), RESET));
            }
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
