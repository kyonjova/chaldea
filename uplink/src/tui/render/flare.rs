use super::*;

pub(super) fn render_flare_panel(
    ctx: &RenderCtx<'_>,
    width: usize,
    max_rows: usize,
) -> Vec<String> {
    let st = ctx.state;
    let inner_w = width.saturating_sub(4).max(30);

    let Some((group_name, grp)) = st.featured_group() else {
        return render_idle_flare_card(ctx, width, inner_w);
    };

    render_active_flare_card(ctx, group_name, grp, width, max_rows, inner_w)
}

fn render_idle_flare_card(ctx: &RenderCtx<'_>, width: usize, inner_w: usize) -> Vec<String> {
    let t = ctx.theme;
    let st = ctx.state;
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
    draw_card(
        &format!(" {}◇ FLARE ENGINE{} ", fg(t.muted), RESET),
        "",
        &body,
        width,
        t.border,
    )
}

struct FlareHeaderFlags {
    is_busy: bool,
    is_pure_diffusion: bool,
    is_pure_video: bool,
    is_pure_encode: bool,
    is_omni: bool,
    is_audio_speech: bool,
    is_audio_diffusion: bool,
    is_dedicated_asr: bool,
    sleeping: bool,
    sleep_level: Option<u8>,
}

fn build_flare_header(
    ctx: &RenderCtx<'_>,
    group_name: &str,
    grp: &LiveGroupView,
    inner_w: usize,
    flags: &FlareHeaderFlags,
) -> (String, String) {
    let t = ctx.theme;
    let detail = grp.detail.as_ref();

    let model_id = detail
        .map(|d| d.model.id.as_str())
        .filter(|s| !s.is_empty())
        .or(grp.model.as_deref())
        .unwrap_or(group_name);

    let pulse = 0.5 + 0.5 * ((ctx.now_s * 4.5) as f32).sin();
    let dot_col = if !grp.serving {
        t.amber
    } else if flags.is_busy {
        lerp_rgb(t.aqua, t.specular, pulse * 0.6)
    } else {
        t.ok
    };
    let clipped_model = clip_plain(model_id, inner_w.saturating_sub(44).max(16));
    let model_text = if flags.is_busy && !ctx.paused {
        animated_gradient_text(&clipped_model, &t.brand, t.specular, ctx.now_s, 0.45, true)
    } else {
        gradient_text(&clipped_model, &t.brand, true)
    };
    let arrows = if flags.is_busy && !ctx.paused {
        format!(" {}", render_arrow_stream(t, t.aqua, ctx.now_s, 3))
    } else {
        String::new()
    };
    let modality_badge = if flags.is_pure_video {
        format!(" {}[VIDEO]{}", fg(t.violet), RESET)
    } else if flags.is_pure_diffusion {
        format!(" {}[DIFFUSION]{}", fg(t.violet), RESET)
    } else if flags.is_audio_diffusion {
        format!(" {}[AUDIO DIFF]{}", fg(t.violet), RESET)
    } else if flags.is_dedicated_asr {
        format!(" {}[ASR]{}", fg(t.aqua), RESET)
    } else if flags.is_pure_encode {
        format!(" {}[ENC]{}", fg(t.aqua), RESET)
    } else if flags.is_omni {
        format!(" {}[OMNI]{}", fg(t.aqua), RESET)
    } else if flags.is_audio_speech {
        format!(" {}[TTS]{}", fg(t.aqua), RESET)
    } else {
        String::new()
    };
    let sleep_badge = if flags.sleeping {
        match flags.sleep_level {
            Some(level) => format!(" {}[SLEEP L{level}]{}", fg(t.amber), RESET),
            None => format!(" {}[SLEEP]{}", fg(t.amber), RESET),
        }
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
        " {}{}✦{} {}{}{}{}{} ",
        fg(dot_col),
        BOLD,
        RESET,
        model_text,
        modality_badge,
        sleep_badge,
        arrows,
        multi_badge
    );

    let mut meta = Vec::new();
    if let Some(d) = detail {
        if let Some(vsize) = d.model.default_video_size.as_deref() {
            if let Some(vsec) = d.model.default_video_seconds.as_deref() {
                meta.push(format!("{vsize} {vsec}s"));
            } else {
                meta.push(vsize.to_owned());
            }
        } else if let Some(res) = d.model.default_resolution.as_deref() {
            meta.push(res.to_owned());
        }
        if d.model.video_i2v {
            meta.push("I2V".to_owned());
        }
        let is_zero_kv_diffusion = flags.is_pure_diffusion || flags.is_audio_diffusion;
        if !is_zero_kv_diffusion && d.model.accepts_image() {
            meta.push("Vision".to_owned());
        }
        if d.model.accepts_video() {
            meta.push("Video-In".to_owned());
        }
        if !flags.is_dedicated_asr && d.model.accepts_audio() {
            meta.push("Audio-In".to_owned());
        }
        if d.model.produces_audio() {
            meta.push("AUD".to_owned());
        }
        if let Some(dim) = d.model.embedding_dim {
            meta.push(format!("dim {dim}"));
        }
        if let Some(sdim) = d.model.score_dim {
            meta.push(format!("score {sdim}"));
        }
        if !is_zero_kv_diffusion && let Some(ctx_len) = d.model.max_model_len {
            meta.push(format!("ctx {}", fmt_compact_int(ctx_len as f64)));
        }
        if !is_zero_kv_diffusion && let Some(chunk) = d.model.prefill_chunk_size {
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

    (title, rtag)
}

fn push_flare_loading_body(
    ctx: &RenderCtx<'_>,
    group_name: &str,
    grp: &LiveGroupView,
    inner_w: usize,
    body: &mut Vec<String>,
) {
    let t = ctx.theme;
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
}

#[allow(clippy::too_many_arguments)]
fn push_flare_kpi_pills(
    ctx: &RenderCtx<'_>,
    grp: &LiveGroupView,
    inner_w: usize,
    dec_val: f64,
    pre_val: f64,
    active_reqs: u64,
    is_busy: bool,
    is_pure_diffusion: bool,
    is_pure_video: bool,
    is_audio_diffusion: bool,
    is_pure_encode: bool,
    body: &mut Vec<String>,
) {
    let t = ctx.theme;
    let latest = grp.latest.as_ref();
    let detail = grp.detail.as_ref();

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

    if is_pure_video {
        let diff = detail.and_then(|d| d.diffusion.as_ref());
        let completed_total = grp.latest.as_ref().map_or(0, |p| p.completed);
        let vid_total = diff.map_or(0, |df| df.videos_total).max(completed_total);
        let variant_count = detail.map_or(0, |d| d.model.video_variants.len());
        let p_vid = render_pill(
            &format!(
                "{}VID{} {}{}{vid_total}{} clips {}·{} {}{}{variant_count}{} var",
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
        let kpi_row = format!("{p_vid} {p_lat} {p_req}");
        if visible_len(&kpi_row) <= inner_w {
            body.push(kpi_row);
        } else {
            body.push(format!("{p_vid} {p_req}"));
            body.push(p_lat);
        }
    } else if is_pure_diffusion {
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
    } else if is_audio_diffusion {
        let completed_total = grp.latest.as_ref().map_or(0, |p| p.completed);
        let steps_tail = detail
            .and_then(|d| d.model.steps.as_ref())
            .map(|s| {
                format!(
                    " {}·{} {}{}{} steps",
                    fg(t.sep),
                    RESET,
                    fg(t.aqua),
                    s.default,
                    RESET
                )
            })
            .unwrap_or_default();
        let p_aud = render_pill(
            &format!(
                "{}AUD{} {}{}{completed_total}{} clips{steps_tail}",
                fg(t.subtext),
                RESET,
                fg(t.violet),
                BOLD,
                RESET,
            ),
            if is_busy { t.hero_bg } else { t.pill_bg },
            ctx.caps,
            false,
        );
        let kpi_row = format!("{p_aud} {p_lat} {p_req}");
        if visible_len(&kpi_row) <= inner_w {
            body.push(kpi_row);
        } else {
            body.push(format!("{p_aud} {p_req}"));
            body.push(p_lat);
        }
    } else if is_pure_encode {
        let enc = detail.and_then(|d| d.encode.as_ref());
        let emb_total = enc.map_or(0, |e| e.embeddings_total);
        let rrk_total = enc.map_or(0, |e| e.rerank_total);
        let p_enc = render_pill(
            &format!(
                "{}ENC{} {}{}{emb_total}{} emb {}·{} {}{}{rrk_total}{} rrk",
                fg(t.subtext),
                RESET,
                fg(t.aqua),
                BOLD,
                RESET,
                fg(t.sep),
                RESET,
                fg(t.violet),
                BOLD,
                RESET,
            ),
            if is_busy { t.hero_bg } else { t.pill_bg },
            ctx.caps,
            false,
        );
        let kpi_row = format!("{p_enc} {p_lat} {p_req}");
        if visible_len(&kpi_row) <= inner_w {
            body.push(kpi_row);
        } else {
            body.push(format!("{p_enc} {p_req}"));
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
    }
}

fn push_flare_waveform(
    ctx: &RenderCtx<'_>,
    group_name: &str,
    grp: &LiveGroupView,
    dec_val: f64,
    max_rows: usize,
    inner_w: usize,
    body: &mut Vec<String>,
) {
    let t = ctx.theme;
    let latest = grp.latest.as_ref();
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

fn push_flare_kv_row(
    ctx: &RenderCtx<'_>,
    grp: &LiveGroupView,
    inner_w: usize,
    body: &mut Vec<String>,
) {
    let t = ctx.theme;
    let Some(p) = grp.latest.as_ref() else {
        return;
    };
    if p.kv_total_tokens == 0 {
        return;
    }
    let detail = grp.detail.as_ref();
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
        .filter(|n| n.reachable && (rank_nodes.is_empty() || rank_nodes.contains(&n.name.as_str())))
        .filter_map(|n| n.memory_free.map(|f| (n.name.as_str(), f)))
        .min_by_key(|&(_, f)| f);
    let relevant_count = ctx
        .state
        .nodes
        .iter()
        .filter(|n| n.reachable && (rank_nodes.is_empty() || rank_nodes.contains(&n.name.as_str())))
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

fn push_flare_diffusion_row(
    t: &Theme,
    d: &crate::prom::FlareDetail,
    inner_w: usize,
    is_pure_diffusion: bool,
    is_pure_video: bool,
    is_audio_diffusion: bool,
    body: &mut Vec<String>,
) {
    let tag = if is_pure_video {
        "VID "
    } else if is_audio_diffusion {
        "ADIF"
    } else if is_pure_diffusion {
        "DIFF"
    } else {
        "OMNI"
    };
    let tag_col = if is_pure_diffusion || is_audio_diffusion {
        t.violet
    } else {
        t.aqua
    };
    let mut row = format!("{}{}{tag:<4}{} ", fg(t.subtext), BOLD, RESET);
    let sep = format!(" {}·{} ", fg(t.sep), RESET);
    let mut parts: Vec<String> = Vec::new();
    if let Some(mod_str) = d.model.modality.as_deref() {
        parts.push(format!("{}{}{mod_str}{}", fg(tag_col), BOLD, RESET));
    }
    if !d.model.video_variants.is_empty() {
        let shown: Vec<String> = d
            .model
            .video_variants
            .iter()
            .take(3)
            .map(|v| {
                if v.seconds.is_empty() {
                    v.size.clone()
                } else {
                    format!("{}@{}s", v.size, v.seconds)
                }
            })
            .collect();
        let extra = if d.model.video_variants.len() > 3 {
            format!(" +{}", d.model.video_variants.len() - 3)
        } else {
            String::new()
        };
        parts.push(format!("{}{}{extra}{}", fg(t.text), shown.join(","), RESET));
    } else if !d.model.resolutions.is_empty() {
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
    if d.model.video_i2v {
        parts.push(format!("{}{}i2v{}", fg(t.ok), BOLD, RESET));
    }
    if d.model.produces_audio() {
        parts.push(format!("{}{}audio{}", fg(t.aqua), BOLD, RESET));
    }
    if d.model.image_editing && !is_pure_video {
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
        if !is_pure_diffusion && (df.images_generations_total > 0 || df.images_edits_total > 0) {
            parts.push(format!(
                "{}img gen:{} edit:{}{}",
                fg(t.aqua),
                df.images_generations_total,
                df.images_edits_total,
                RESET
            ));
        }
        if !is_pure_diffusion && df.videos_total > 0 {
            parts.push(format!("{}vid:{}{}", fg(t.aqua), df.videos_total, RESET));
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

fn push_flare_encode_row(
    t: &Theme,
    d: &crate::prom::FlareDetail,
    inner_w: usize,
    body: &mut Vec<String>,
) {
    let mut row = format!("{}{}ENC {} ", fg(t.subtext), BOLD, RESET);
    let sep = format!(" {}·{} ", fg(t.sep), RESET);
    let mut parts: Vec<String> = Vec::new();
    let mode_lbl = if let Some(mod_str) = d.model.modality.as_deref() {
        mod_str
    } else if d.model.serves_embeddings() && d.model.serves_rerank() {
        "embeddings+rerank"
    } else if d.model.serves_embeddings() {
        "embeddings"
    } else {
        "rerank"
    };
    parts.push(format!("{}{}{mode_lbl}{}", fg(t.aqua), BOLD, RESET));
    if let Some(dim) = d.model.embedding_dim {
        parts.push(format!("{}dim {dim}{}", fg(t.text), RESET));
    }
    if let Some(sdim) = d.model.score_dim {
        parts.push(format!("{}score {sdim}{}", fg(t.text), RESET));
    }
    if let Some(enc) = &d.encode
        && enc.encode_launches > 0
    {
        parts.push(format!(
            "{}graphs enc:{}{}",
            fg(t.muted),
            fmt_compact_int(enc.encode_launches as f64),
            RESET
        ));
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

fn fmt_latency_sec(s: f64) -> String {
    if s < 0.1 {
        format!("{:.1}ms", s * 1000.0)
    } else if s < 1.0 {
        format!("{:.0}ms", s * 1000.0)
    } else {
        format!("{s:.2}s")
    }
}

fn push_flare_request_metrics_row(
    t: &Theme,
    rm: &crate::prom::RequestMetricsDetail,
    inner_w: usize,
    body: &mut Vec<String>,
) {
    let mut parts: Vec<String> = Vec::new();
    if let Some(ttft) = rm.ttft_seconds.as_ref()
        && let Some(p50) = ttft.p50
    {
        let p95_tail = ttft
            .p95
            .map(|p95| format!("/{}", fmt_latency_sec(p95)))
            .unwrap_or_default();
        parts.push(format!(
            "{}TTFT{} {}{}{}{p95_tail}{}",
            fg(t.muted),
            RESET,
            fg(t.ok),
            BOLD,
            fmt_latency_sec(p50),
            RESET
        ));
    }
    if let Some(tpot) = rm.tpot_seconds.as_ref()
        && let Some(p50) = tpot.p50
    {
        parts.push(format!(
            "{}TPOT{} {}{}{}{}",
            fg(t.muted),
            RESET,
            fg(t.text),
            BOLD,
            fmt_latency_sec(p50),
            RESET
        ));
    }
    if let Some(hit) = rm
        .prefix_cache_live_token_hit_rate
        .or(rm.prefix_cache_token_hit_rate)
    {
        let hit_col = if hit >= 0.5 { t.ok } else { t.subtext };
        parts.push(format!(
            "{}tok hit{} {}{}{:.1}%{}",
            fg(t.muted),
            RESET,
            fg(hit_col),
            BOLD,
            hit * 100.0,
            RESET
        ));
    }
    if let Some(host_hit) = rm
        .host_cache_live_token_hit_rate
        .or(rm.host_cache_token_hit_rate)
    {
        let hit_col = if host_hit >= 0.5 { t.ok } else { t.subtext };
        parts.push(format!(
            "{}host hit{} {}{}{:.1}%{}",
            fg(t.muted),
            RESET,
            fg(hit_col),
            BOLD,
            host_hit * 100.0,
            RESET
        ));
    }
    if rm.parked_requests > 0 {
        parts.push(format!(
            "{}{}parked {}{}",
            fg(t.amber),
            BOLD,
            rm.parked_requests,
            RESET
        ));
    }
    if rm.admission_rejections_total > 0 {
        parts.push(format!(
            "{}{}rej {}{}",
            fg(t.crimson),
            BOLD,
            rm.admission_rejections_total,
            RESET
        ));
    }
    if parts.is_empty() {
        return;
    }
    let sep = format!(" {}·{} ", fg(t.sep), RESET);
    let mut row = format!("{}{}LAT  {} ", fg(t.subtext), BOLD, RESET);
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

fn push_flare_host_cache_row(t: &Theme, d: &crate::prom::FlareDetail, body: &mut Vec<String>) {
    if !(d.host_cache_mem_bytes > 0
        || d.host_cache_disk_bytes > 0
        || d.host_cache_in_bps > 0.0
        || d.host_cache_out_bps > 0.0)
    {
        return;
    }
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

fn push_flare_kv_pages_row(t: &Theme, d: &crate::prom::FlareDetail, body: &mut Vec<String>) {
    let has_any = d.request_kv_pages.is_some()
        || d.request_kv_tokens.is_some()
        || d.reserved_kv_pages.is_some()
        || d.kv_cache_usage_ratio.is_some()
        || d.cached_kv_pages_pinned.is_some()
        || d.cached_kv_pages_idle.is_some();
    if !has_any {
        return;
    }
    let mut parts = Vec::new();
    if let Some(ratio) = d.kv_cache_usage_ratio {
        parts.push(format!("usage {:.0}%", ratio * 100.0));
    }
    if let Some(pages) = d.request_kv_pages {
        parts.push(format!("request {pages} pages"));
    }
    if let Some(tokens) = d.request_kv_tokens {
        parts.push(format!("{tokens} tok"));
    }
    if let Some(pages) = d.reserved_kv_pages {
        parts.push(format!("reserved {pages} pages"));
    }
    if let Some(pages) = d.cached_kv_pages_pinned {
        parts.push(format!("pinned {pages}"));
    }
    if let Some(pages) = d.cached_kv_pages_idle {
        parts.push(format!("idle {pages}"));
    }
    body.push(format!(
        "{}{}KV PAGES {}{}",
        fg(t.subtext),
        BOLD,
        parts.join(" · "),
        RESET
    ));
}

fn push_flare_process_row(t: &Theme, d: &crate::prom::FlareDetail, body: &mut Vec<String>) {
    let has_any = d.process_resident_memory_bytes.is_some()
        || d.process_virtual_memory_bytes.is_some()
        || d.process_cpu_seconds_total.is_some()
        || d.process_open_fds.is_some()
        || d.process_max_fds.is_some();
    if !has_any {
        return;
    }
    let mut parts = Vec::new();
    if let Some(bytes) = d.process_resident_memory_bytes {
        parts.push(format!("RSS {}", fmt_bytes_gib(bytes)));
    }
    if let Some(bytes) = d.process_virtual_memory_bytes {
        parts.push(format!("VSZ {}", fmt_bytes_gib(bytes)));
    }
    if let Some(seconds) = d.process_cpu_seconds_total {
        parts.push(format!("CPU {seconds:.1}s"));
    }
    match (d.process_open_fds, d.process_max_fds) {
        (Some(open), Some(max)) => parts.push(format!("fds {open}/{max}")),
        (Some(open), None) => parts.push(format!("fds {open}")),
        (None, Some(max)) => parts.push(format!("fds ?/{max}")),
        (None, None) => {}
    }
    body.push(format!(
        "{}{}PROCESS {}{}",
        fg(t.subtext),
        BOLD,
        parts.join(" · "),
        RESET
    ));
}

fn push_flare_engram_row(
    t: &Theme,
    eg: &crate::prom::EngramDetail,
    inner_w: usize,
    body: &mut Vec<String>,
) {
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

fn push_flare_mtp_rows(t: &Theme, grp: &LiveGroupView, body: &mut Vec<String>) {
    let latest = grp.latest.as_ref();
    let detail = grp.detail.as_ref();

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
        let depth_s = d
            .speculative_draft_tokens
            .filter(|&n| n > 0)
            .map(|n| format!(" {}·{} {}d{n}{}", fg(t.sep), RESET, fg(t.aqua), RESET))
            .unwrap_or_default();
        let swap_s = if d.swapped_requests > 0 {
            format!(
                "  {}{}swap {}{}",
                fg(t.amber),
                BOLD,
                d.swapped_requests,
                RESET
            )
        } else {
            String::new()
        };
        body.push(format!(
            "{}{}MTP  {} {}{}{tps_s}{} {}·{} {}{}{acc_s}{}{depth_s} {}({} rounds){}{swap_s}{g_str}",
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
        && (p.mean_toks_per_step.is_some()
            || p.accept_rate.is_some()
            || p.acceptance.is_some()
            || p.depth.is_some())
    {
        let tau = p
            .mean_toks_per_step
            .or_else(|| p.acceptance.map(|v| 1.0 + v))
            .map(|v| format!("{v:.2} tok/step"))
            .unwrap_or_else(|| "--".to_owned());
        let acc = p
            .accept_rate
            .map(|v| format!("{:.1}% accept", v * 100.0))
            .or_else(|| p.acceptance.map(|v| format!("{v:.2} acc/rnd")))
            .unwrap_or_else(|| "--".to_owned());
        let depth = p
            .depth
            .map(|v| {
                format!(
                    " {}·{} {}{v:.2} depth{}",
                    fg(t.sep),
                    RESET,
                    fg(t.muted),
                    RESET
                )
            })
            .unwrap_or_default();
        body.push(format!(
            "{}{}MTP  {} {}{}{tau}{} {}·{} {}{}{acc}{}{depth}",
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
            RESET
        ));
    }
}

fn push_flare_running_op_tail(ctx: &RenderCtx<'_>, inner_w: usize, body: &mut Vec<String>) {
    let t = ctx.theme;
    let Some(op) = ctx
        .state
        .operation
        .as_ref()
        .filter(|o| o.state == "running")
    else {
        return;
    };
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

    let dec_val = latest.map(|p| p.generation_tps).unwrap_or(0.0);
    let pre_val = latest.map(|p| p.prefill_tps).unwrap_or(0.0);
    let active_reqs = latest.map(|p| p.active).unwrap_or(0);
    let is_busy = active_reqs > 0 || dec_val > 1.0 || pre_val > 1.0;
    let is_pure_diffusion = detail.is_some_and(|d| d.model.is_pure_diffusion());
    let is_pure_video = detail.is_some_and(|d| d.model.is_pure_video());
    let is_pure_encode = detail.is_some_and(|d| d.model.is_pure_encode());
    let is_omni = detail.is_some_and(|d| d.model.is_omni());
    let is_audio_speech = detail.is_some_and(|d| d.model.produces_audio_speech());
    let is_audio_diffusion = detail.is_some_and(|d| d.model.is_audio_diffusion());
    let is_dedicated_asr = detail.is_some_and(|d| d.model.is_dedicated_audio_transcription());
    let is_zero_kv = is_pure_diffusion || is_audio_diffusion || is_pure_encode;
    let sleeping = grp.sleeping || detail.is_some_and(|d| d.sleeping);
    let sleep_level = grp.sleep_level;

    let flags = FlareHeaderFlags {
        is_busy: is_busy && !sleeping,
        is_pure_diffusion,
        is_pure_video,
        is_pure_encode,
        is_omni,
        is_audio_speech,
        is_audio_diffusion,
        is_dedicated_asr,
        sleeping,
        sleep_level,
    };
    let (title, rtag) = build_flare_header(ctx, group_name, grp, inner_w, &flags);
    let mut body = Vec::new();

    if !grp.serving {
        push_flare_loading_body(ctx, group_name, grp, inner_w, &mut body);
        return draw_card(&title, &rtag, &body, width, t.amber);
    }

    // 1. KPI pills + 2. Live decode tok/s waveform
    push_flare_kpi_pills(
        ctx,
        grp,
        inner_w,
        dec_val,
        pre_val,
        active_reqs,
        is_busy,
        is_pure_diffusion,
        is_pure_video,
        is_audio_diffusion,
        is_pure_encode,
        &mut body,
    );
    if !is_zero_kv {
        push_flare_waveform(ctx, group_name, grp, dec_val, max_rows, inner_w, &mut body);
    }

    // 3. Stacked KV cache bar (suppressed for zero-KV diffusion, audio-diffusion, and encode cores)
    if !is_zero_kv {
        push_flare_kv_row(ctx, grp, inner_w, &mut body);
    }

    // 3b. Diffusion / Video / Audio-Diffusion / Omni capability & graph launch row
    if let Some(d) = detail
        && (is_pure_diffusion || is_audio_diffusion || is_omni)
    {
        push_flare_diffusion_row(
            t,
            d,
            inner_w,
            is_pure_diffusion,
            is_pure_video,
            is_audio_diffusion,
            &mut body,
        );
    }

    // 3c. Stateless ENCODE (embeddings / rerank) summary row
    if let Some(d) = detail
        && is_pure_encode
    {
        push_flare_encode_row(t, d, inner_w, &mut body);
    }

    // 4. Optional request histograms/pressure, DRAM/NVMe host cache, KV pages, process & Engram
    if let Some(d) = detail {
        if let Some(rm) = d.request_metrics.as_ref() {
            push_flare_request_metrics_row(t, rm, inner_w, &mut body);
        }
        push_flare_host_cache_row(t, d, &mut body);
        push_flare_kv_pages_row(t, d, &mut body);
        push_flare_process_row(t, d, &mut body);
        if let Some(eg) = d.engram.as_ref() {
            push_flare_engram_row(t, eg, inner_w, &mut body);
        }
    }

    // 5. MTP speculative decoding & CUDA graphs (rich Prometheus detail, fallback to Orbit rates)
    push_flare_mtp_rows(t, grp, &mut body);
    push_flare_running_op_tail(ctx, inner_w, &mut body);

    let bcol = if is_busy {
        let breathe = 0.35 + 0.28 * ((ctx.now_s * 3.2) as f32).sin().abs();
        lerp_rgb(t.border, t.aqua, breathe)
    } else {
        t.border
    };
    draw_card(&title, &rtag, &body, width, bcol)
}
