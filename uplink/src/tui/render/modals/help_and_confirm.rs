use super::*;

pub(super) fn render_help_modal(ctx: &RenderCtx<'_>, cols: usize) -> Vec<String> {
    let t = ctx.theme;
    let w = cols.saturating_sub(6).clamp(64, 114);
    let inner = w.saturating_sub(4);
    let mut body = Vec::new();

    let left_rows: [(&str, &str); 10] = [
        ("m", "Models & saved groups launcher / switcher"),
        ("v", "Aux services (←/→ node tab, ↑/↓ service, l logs)"),
        ("b", "Astrolabe benchmarks (1–0, s/t SPEED-Bench)"),
        ("l", "Live logs for featured group (f follow, w wrap)"),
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

pub(super) fn render_themes_modal(
    ctx: &RenderCtx<'_>,
    selected: usize,
    cols: usize,
) -> Vec<String> {
    let t = ctx.theme;
    let w = cols.saturating_sub(8).clamp(62, 92);
    let inner = w.saturating_sub(4);
    let clamped = selected.min(THEMES.len().saturating_sub(1));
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

pub(super) fn render_confirm_modal(
    ctx: &RenderCtx<'_>,
    title: &str,
    message: &str,
    danger: bool,
    can_drain: bool,
    cols: usize,
) -> Vec<String> {
    let t = ctx.theme;
    let w = (cols.saturating_sub(10)).clamp(50, 78);
    let inner = w.saturating_sub(4);
    let accent = if danger { t.crimson } else { t.amber };
    let mut body = Vec::new();
    for chunk in wrap_plain(message, inner) {
        body.push(format!("{}{}{}", fg(t.text), chunk, RESET));
    }
    body.push(String::new());
    if can_drain {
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
