use super::multipart::{MultipartScan, rewrite_multipart_model_ranges};
use super::*;

const MAX_CHUNK_TRAILER_BYTES: usize = 16 * 1024;
const MAX_INFORMATIONAL_RESPONSES: usize = 16;

fn order_by_load<'a>(matches: Vec<&'a RouteTarget>, rr: &AtomicUsize) -> Vec<&'a RouteTarget> {
    if matches.len() <= 1 {
        return matches;
    }
    // Prefer awake (`sleeping == false`) replicas strictly ahead of sleeping replicas so an awake
    // peer serves immediately without triggering an unnecessary wake.
    let mut by_load: BTreeMap<(bool, u64), Vec<&RouteTarget>> = BTreeMap::new();
    for t in matches {
        by_load.entry((t.sleeping, t.load)).or_default().push(t);
    }
    let tick = rr.fetch_add(1, Ordering::Relaxed);
    let mut ordered = Vec::new();
    for (_, mut tier) in by_load {
        if tier.len() > 1 {
            let offset = tick % tier.len();
            tier.rotate_left(offset);
        }
        ordered.extend(tier);
    }
    ordered
}

/// Rank all serving replicas for `requested_model` from best to worst.
///
/// Exact match on served `model` ID takes priority, with fallback to exact `group` name and an
/// optional `model_map`-resolved target group. Replicas are ordered by ascending effective load
/// (`max(metrics_load, local_inflight)`), with equal-load tiers rotated via round-robin so both
/// `TP2 + TP2` and `4× TP1` bursts spread evenly and connect failures can fail over safely.
pub(super) fn rank_targets<'a>(
    targets: &'a [RouteTarget],
    requested_model: &str,
    mapped_group: Option<&str>,
    rr: &AtomicUsize,
) -> Vec<&'a RouteTarget> {
    let mut matches: Vec<&RouteTarget> = targets
        .iter()
        .filter(|t| t.model == requested_model)
        .collect();
    if matches.is_empty() {
        matches = targets
            .iter()
            .filter(|t| t.group == requested_model)
            .collect();
    }
    if matches.is_empty()
        && let Some(g) = mapped_group
    {
        matches = targets.iter().filter(|t| t.group == g).collect();
    }
    order_by_load(matches, rr)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RouteKind {
    Chat,
    Image,
    VideoCreate,
    AudioSpeech,
    AudioTranscription,
    Embeddings,
    Rerank,
    Tokenize,
}

impl RouteKind {
    fn from_path(path: &str) -> Self {
        let clean = path.trim_end_matches('/');
        if clean.starts_with("/v1/images/") {
            Self::Image
        } else if clean == "/v1/videos" {
            Self::VideoCreate
        } else if clean == "/v1/audio/speech" {
            Self::AudioSpeech
        } else if matches!(clean, "/v1/audio/transcriptions" | "/v1/audio/translations") {
            Self::AudioTranscription
        } else if clean == "/v1/embeddings" {
            Self::Embeddings
        } else if matches!(clean, "/v1/rerank" | "/rerank") {
            Self::Rerank
        } else if matches!(clean, "/tokenize" | "/v1/tokenize") {
            Self::Tokenize
        } else {
            Self::Chat
        }
    }

    fn supports_capability_omitted_model(self) -> bool {
        matches!(
            self,
            Self::Image
                | Self::VideoCreate
                | Self::AudioSpeech
                | Self::AudioTranscription
                | Self::Embeddings
                | Self::Rerank
        )
    }

    fn capability_phrase(self) -> &'static str {
        match self {
            Self::Image => "image-producing",
            Self::VideoCreate => "video-producing",
            Self::AudioSpeech => "audio-speech-producing",
            Self::AudioTranscription => "audio-transcription-capable",
            Self::Embeddings => "embedding-capable",
            Self::Rerank => "rerank-capable",
            Self::Chat | Self::Tokenize => "text-capable",
        }
    }

    fn matches_meta(self, meta: &ModelMetadata) -> bool {
        match self {
            Self::Image => meta.produces_image(),
            Self::VideoCreate => meta.produces_video(),
            Self::AudioSpeech => meta.produces_audio_speech(),
            Self::AudioTranscription => meta.serves_audio_transcription(),
            Self::Embeddings => meta.serves_embeddings(),
            Self::Rerank => meta.serves_rerank(),
            Self::Chat | Self::Tokenize => meta.serves_chat_text(),
        }
    }

    fn matches_active_alias(self, meta: Option<&ModelMetadata>) -> bool {
        match self {
            Self::Chat | Self::Tokenize => meta.is_none_or(ModelMetadata::serves_chat_text),
            Self::Image
            | Self::VideoCreate
            | Self::AudioSpeech
            | Self::AudioTranscription
            | Self::Embeddings
            | Self::Rerank => meta.is_some_and(|meta| self.matches_meta(meta)),
        }
    }
}

/// Re-rank targets after waking `wake_group` without advancing `app.openai.rr_counter`, pinning
/// any live target belonging to `wake_group` first so an unwoken sleeping sibling replica is
/// never rotated ahead of the freshly woken replica.
pub(super) fn rank_post_wake_targets<'a>(
    targets: &'a [RouteTarget],
    requested_model: &str,
    mapped_group: Option<&str>,
    is_active_alias: bool,
    route_kind: RouteKind,
    wake_group: &str,
) -> Vec<&'a RouteTarget> {
    let no_rr = AtomicUsize::new(0);
    let mut ranked = rank_targets(targets, requested_model, mapped_group, &no_rr);
    if ranked.is_empty() && is_active_alias {
        ranked = rank_active_alias_targets(targets, route_kind, &no_rr);
    }
    if ranked.iter().any(|t| t.group == wake_group) {
        let mut pinned = Vec::with_capacity(ranked.len());
        let mut rest = Vec::with_capacity(ranked.len());
        for t in ranked {
            if t.group == wake_group {
                pinned.push(t);
            } else {
                rest.push(t);
            }
        }
        pinned.extend(rest);
        ranked = pinned;
    }
    ranked
}

/// Rank currently serving targets for `active_model_alias`, preferring targets matching the
/// requested endpoint modality (image/video/audio-speech/embedding/rerank/text) when mixed models
/// are loaded simultaneously.
pub(super) fn rank_active_alias_targets<'a>(
    targets: &'a [RouteTarget],
    route_kind: RouteKind,
    rr: &AtomicUsize,
) -> Vec<&'a RouteTarget> {
    let preferred: Vec<&RouteTarget> = targets
        .iter()
        .filter(|target| route_kind.matches_active_alias(target.model_meta.as_ref()))
        .collect();
    let pool = if preferred.is_empty() {
        targets.iter().collect()
    } else {
        preferred
    };
    order_by_load(pool, rr)
}

fn sanitize_header_snippet(headers: &HeaderMap, name: &str, max_len: usize) -> Option<String> {
    let raw = headers.get(name)?.to_str().ok()?.trim();
    if raw.is_empty() {
        return None;
    }
    let cleaned: String = raw
        .chars()
        .filter(|c| !c.is_control())
        .take(max_len)
        .collect();
    (!cleaned.is_empty()).then_some(cleaned)
}

pub(super) fn extract_hotswap_caller(
    extensions: &axum::http::Extensions,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
) -> HotswapCaller {
    let client_ip = extensions
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|c| c.0.ip().to_string());
    let forwarded_for = sanitize_header_snippet(headers, "x-forwarded-for", 128)
        .or_else(|| sanitize_header_snippet(headers, "x-real-ip", 128));
    let user_agent = sanitize_header_snippet(headers, "user-agent", 160);
    let path_clean: String = uri
        .path()
        .chars()
        .filter(|c| !c.is_control())
        .take(128)
        .collect();
    HotswapCaller {
        client_ip,
        forwarded_for,
        user_agent,
        path: (!path_clean.is_empty()).then_some(path_clean),
    }
}

pub(super) fn is_hop_by_hop_or_stripped(name: &str) -> bool {
    chaldea_prism::headers::is_hop_by_hop_header(name)
        || chaldea_prism::headers::is_request_framing_header(name)
        || chaldea_prism::headers::is_browser_origin_header(name)
        || name.eq_ignore_ascii_case("authorization")
        || name.eq_ignore_ascii_case("x-api-key")
        || name.eq_ignore_ascii_case(chaldea_prism::headers::HEADER_CHALDEA_MODEL)
}

/// Strip encoding and conditional-cache headers when Chaldea needs to parse an upstream JSON
/// response body (e.g. `POST /v1/videos` sticky job registration or `GET /v1/videos/{id}`).
pub(super) fn strip_headers_for_json_inspect(headers: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::new();
    for (k, v) in headers {
        let name = k.as_str();
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "accept-encoding" | "if-none-match" | "if-modified-since" | "range" | "if-range"
        ) {
            continue;
        }
        out.append(k.clone(), v.clone());
    }
    out
}

/// Parse an upstream `http://` base URL into `(host, port, base_path)`.
/// Requires an explicit `http://` scheme so `https://` and scheme typos (e.g. `htp://`) fail clearly.
pub(super) fn parse_upstream_http_url(raw: &str) -> Result<(String, u16, String), String> {
    let trimmed = raw.trim();
    if trimmed.starts_with("https://") {
        return Err(format!(
            "HTTPS upstream '{trimmed}' is not supported by the OpenAI pass-through router; use an http:// endpoint on the private LAN"
        ));
    }
    let Some(without_scheme) = trimmed.strip_prefix("http://") else {
        return Err(format!(
            "Upstream URL '{trimmed}' must start with 'http://'"
        ));
    };
    let without_frag = without_scheme
        .split_once('#')
        .map_or(without_scheme, |(b, _)| b);
    let without_query = without_frag
        .split_once('?')
        .map_or(without_frag, |(b, _)| b);
    let (authority, base_path) = match without_query.split_once('/') {
        Some((a, p)) => {
            let clean = p.trim_end_matches('/');
            if clean.is_empty() {
                (a, String::new())
            } else {
                (a, format!("/{clean}"))
            }
        }
        None => (without_query, String::new()),
    };
    let (host, port) = parse_http_url(&format!("http://{authority}"))
        .ok_or_else(|| format!("Cannot parse upstream URL '{trimmed}'"))?;
    Ok((host, port, base_path))
}

enum ParsedRequestBody {
    Json(Value),
    Multipart {
        boundary: String,
        scan: MultipartScan,
    },
}

pub(super) async fn proxy_v1_post(
    State(app): State<Arc<App>>,
    extensions: axum::http::Extensions,
    method: Method,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body_res: Result<Bytes, BytesRejection>,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();

    if let Err(msg) = chaldea_prism::headers::single_content_type(&headers) {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_content_type",
            msg,
        );
    }

    let body = match body_res {
        Ok(b) => b,
        Err(rej) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            let code = if rej.status() == StatusCode::PAYLOAD_TOO_LARGE {
                "payload_too_large"
            } else {
                "invalid_body"
            };
            return openai_error(rej.status(), "invalid_request_error", code, rej.body_text());
        }
    };

    let (parsed_body, explicit_model): (ParsedRequestBody, Option<String>) =
        if is_multipart_form_data(&headers) {
            let Some(boundary) =
                chaldea_prism::multipart::extract_multipart_boundary_from_headers(&headers)
            else {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "invalid_multipart",
                    "multipart/form-data Content-Type must include a valid boundary parameter",
                );
            };
            let body_for_scan = body.clone();
            let boundary_for_scan = boundary.clone();
            let scan_res = tokio::task::spawn_blocking(move || {
                scan_multipart_model_fields(&body_for_scan, &boundary_for_scan)
            })
            .await;
            let scan = match scan_res {
                Ok(Ok(s)) => s,
                Ok(Err(msg)) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "invalid_multipart",
                        msg,
                    );
                }
                Err(_) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "server_error",
                        "multipart_scan_failed",
                        "Failed to inspect multipart request body",
                    );
                }
            };
            let model = scan.model.clone();
            (ParsedRequestBody::Multipart { boundary, scan }, model)
        } else {
            let parsed: Value = match serde_json::from_slice::<Value>(&body) {
                Ok(v) if v.is_object() => v,
                Ok(_) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "invalid_json",
                        "Request body must be a JSON object",
                    );
                }
                Err(err) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "invalid_json",
                        format!("Request body must be valid JSON: {err}"),
                    );
                }
            };
            let model = parsed
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            (ParsedRequestBody::Json(parsed), model)
        };

    let policy = resolve_policy_warm(&app).await;
    let mut targets = collect_targets(&app);
    let model_was_explicit = explicit_model.is_some();
    let route_kind = RouteKind::from_path(uri.path());
    let is_video_create = route_kind == RouteKind::VideoCreate;
    let is_tokenize = route_kind == RouteKind::Tokenize;
    let requested_model = match explicit_model {
        Some(m) => m,
        None if route_kind.supports_capability_omitted_model() => {
            let capability = route_kind.capability_phrase();
            let matches_route = |target: &RouteTarget| {
                target
                    .model_meta
                    .as_ref()
                    .is_some_and(|meta| route_kind.matches_meta(meta))
            };
            let matched_models: Vec<String> = targets
                .iter()
                .filter(|target| matches_route(target))
                .map(|t| t.model.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            if matched_models.len() == 1 {
                matched_models.into_iter().next().unwrap()
            } else if matched_models.is_empty()
                && let Some(ref policy) = policy
            {
                let live_ids: BTreeSet<String> = targets.iter().map(|t| t.model.clone()).collect();
                let mut dormant_by_group: BTreeMap<String, String> = BTreeMap::new();
                for d in collect_dormant_hotswap_entries(&app, policy, &targets, &live_ids) {
                    if d.model_meta
                        .as_ref()
                        .is_some_and(|meta| route_kind.matches_meta(meta))
                    {
                        dormant_by_group.entry(d.group).or_insert(d.id);
                    }
                }
                if dormant_by_group.len() == 1 {
                    dormant_by_group.into_values().next().unwrap()
                } else {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "missing_model",
                        format!(
                            "Request omitted 'model' and no unambiguous active or dormant {capability} model is configured; specify 'model' explicitly"
                        ),
                    );
                }
            } else {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                let msg = if matched_models.is_empty() {
                    format!(
                        "Request omitted 'model' and no active {capability} model is currently served"
                    )
                } else {
                    format!(
                        "Request omitted 'model' and multiple {capability} models are active ({}); specify 'model' explicitly",
                        matched_models.join(", ")
                    )
                };
                return openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "missing_model",
                    msg,
                );
            }
        }
        None if is_tokenize => {
            let eligible: BTreeSet<String> = targets
                .iter()
                .filter(|target| {
                    target
                        .model_meta
                        .as_ref()
                        .is_none_or(ModelMetadata::serves_chat_text)
                })
                .map(|target| target.model.clone())
                .collect();
            match eligible.len() {
                1 => eligible.into_iter().next().expect("single eligible model"),
                0 => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "missing_model",
                        "Request omitted 'model' and no active text-capable model is served; start a text model or specify 'model' explicitly",
                    );
                }
                _ => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "missing_model",
                        format!(
                            "Request omitted 'model' and multiple text-capable models are active ({}); specify 'model' explicitly",
                            eligible.into_iter().collect::<Vec<_>>().join(", ")
                        ),
                    );
                }
            }
        }
        None => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "missing_model",
                "Request body must include a non-empty 'model' field",
            );
        }
    };

    let is_active_alias = app
        .config
        .openai
        .effective_active_model_alias()
        .is_some_and(|alias| alias == requested_model);
    let mapped_group = policy
        .as_ref()
        .and_then(|p| p.alias_target(&requested_model))
        .map(str::to_owned);
    let mut ranked = rank_targets(
        &targets,
        &requested_model,
        mapped_group.as_deref(),
        &app.openai.rr_counter,
    );
    if ranked.is_empty() && is_active_alias {
        ranked = rank_active_alias_targets(&targets, route_kind, &app.openai.rr_counter);
        if ranked.is_empty() {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "no_active_model",
                format!(
                    "Active model alias '{requested_model}' cannot route because no model is currently serving (hotswap is disabled for active alias)"
                ),
            );
        }
    }
    if ranked.is_empty()
        && !is_active_alias
        && let Some(target_group) = policy
            .as_ref()
            .and_then(|p| p.resolve_target(&app, &requested_model))
    {
        if is_tokenize {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "model_not_loaded",
                format!(
                    "Model '{requested_model}' maps to dormant group '{target_group}'; start it before calling /tokenize (tokenization does not trigger cold hotswap)"
                ),
            );
        }
        let caller = extract_hotswap_caller(&extensions, &headers, &uri);
        if let Err(err_resp) =
            ensure_hotswapped_group(&app, &target_group, &requested_model, caller).await
        {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return *err_resp;
        }
        targets = collect_targets(&app);
        ranked = rank_targets(
            &targets,
            &requested_model,
            Some(target_group.as_str()),
            &app.openai.rr_counter,
        );
    }
    if ranked.is_empty() {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        let available: Vec<&str> = targets
            .iter()
            .map(|t| t.model.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let detail = if available.is_empty() {
            format!("Model '{requested_model}' is not currently served (no active models)")
        } else {
            format!(
                "Model '{requested_model}' is not currently served; active models: {}",
                available.join(", ")
            )
        };
        return openai_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "model_not_found",
            detail,
        );
    }

    if !is_tokenize && app.config.openai.hotswap.wake_sleeping_groups && ranked[0].sleeping {
        let caller = extract_hotswap_caller(&extensions, &headers, &uri);
        let max_wakes = ranked.len();
        for _ in 0..max_wakes {
            if !ranked[0].sleeping {
                break;
            }
            let wake_group = ranked[0].group.clone();
            if let Err(err_resp) = ensure_group_awake(&app, &wake_group, caller.clone()).await {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
            targets = collect_targets(&app);
            ranked = rank_post_wake_targets(
                &targets,
                &requested_model,
                mapped_group.as_deref(),
                is_active_alias,
                route_kind,
                &wake_group,
            );
            if ranked.is_empty() {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "model_not_loaded",
                    format!("Group '{wake_group}' is no longer serving after wake; retry shortly"),
                );
            }
            if ranked[0].group == wake_group {
                break;
            }
        }
    }

    // Reserve the top-ranked target synchronously before any connect or Orbit host resolution
    // `.await` so idle-unload ticks cannot stop it while the connection is being established.
    let initial_guard = app.openai.acquire_inflight(&ranked[0].group);
    let (target, stream, logical_host, port, base_path, inflight_guard) =
        match connect_first_target(&app, &ranked, initial_guard).await {
            Ok(conn) => conn,
            Err(err_resp) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
        };
    app.store.touch_group_activity(&target.group);

    // Rewrite `"model"` when routed via group-name alias OR when omitted on `/v1/images/*`,
    // `POST /v1/videos`, `POST /v1/audio/speech`, `POST /v1/audio/transcriptions`,
    // `POST /v1/audio/translations`, `POST /v1/embeddings`, `POST /v1/rerank`, `POST /rerank`,
    // or `POST /tokenize` and auto-routed, so strict OpenAI/Helios upstreams always receive the
    // exact served model ID.
    let needs_model_write = !model_was_explicit || requested_model != target.model;
    let forward_body: Bytes = if needs_model_write {
        match parsed_body {
            ParsedRequestBody::Json(mut parsed) => {
                let Some(obj) = parsed.as_object_mut() else {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "invalid_json",
                        "Request body must be a JSON object",
                    );
                };
                obj.insert("model".into(), json!(target.model));
                Bytes::from(parsed.to_string())
            }
            ParsedRequestBody::Multipart { boundary, scan } => {
                match rewrite_multipart_model_ranges(&body, &boundary, &scan, &target.model, true) {
                    Some(rebuilt) => Bytes::from(rebuilt),
                    None => {
                        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                        return openai_error(
                            StatusCode::BAD_REQUEST,
                            "invalid_request_error",
                            "invalid_multipart",
                            "invalid multipart/form-data payload",
                        );
                    }
                }
            }
        }
    } else {
        body
    };

    let raw_pq = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/v1/chat/completions");
    let normalized_video_pq: String;
    let incoming_pq = if is_video_create && uri.path() == "/v1/videos/" {
        normalized_video_pq = match uri.query() {
            Some(q) => format!("/v1/videos?{q}"),
            None => "/v1/videos".to_owned(),
        };
        normalized_video_pq.as_str()
    } else {
        raw_pq
    };
    let forward_headers = if is_video_create && method == Method::POST {
        Some(strip_headers_for_json_inspect(&headers))
    } else {
        None
    };
    let header_timeout = app.openai.effective_response_header_timeout(&app);
    let upstream = match write_and_read_upstream_head(
        stream,
        &logical_host,
        port,
        &base_path,
        &method,
        incoming_pq,
        forward_headers.as_ref().unwrap_or(&headers),
        &forward_body,
        true,
        header_timeout,
    )
    .await
    {
        Ok(resp) => resp,
        Err(err_resp) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return *err_resp;
        }
    };

    if is_video_create && method == Method::POST {
        return finish_video_create_response(
            &app,
            &target.group,
            &target.url,
            upstream,
            inflight_guard,
        )
        .await;
    }

    stream_upstream_response(&app, target.group.clone(), upstream, inflight_guard)
}

pub(super) struct UpstreamHttpResponse {
    pub(super) status: StatusCode,
    pub(super) headers: Vec<(HeaderName, HeaderValue)>,
    pub(super) is_chunked: bool,
    pub(super) content_length: Option<u64>,
    pub(super) leftover: Vec<u8>,
    pub(super) stream: TcpStream,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn send_upstream_http(
    app: &App,
    url: &str,
    group: &str,
    method: &Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: &[u8],
    default_json_ct: bool,
    inflight_guard: InflightGuard,
) -> Result<(UpstreamHttpResponse, InflightGuard), Box<Response>> {
    let (logical_host, port, base_path) = match parse_upstream_http_url(url) {
        Ok(parts) => parts,
        Err(msg) => {
            return Err(Box::new(openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "bad_upstream_url",
                msg,
            )));
        }
    };
    let connect_host = app.openai.resolve_orbit_host(app, &logical_host).await;
    let connect_timeout = app.openai.effective_connect_timeout(app);
    let stream = match tokio::time::timeout(
        connect_timeout,
        TcpStream::connect((connect_host.as_str(), port)),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(err)) => {
            return Err(Box::new(openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "upstream_unreachable",
                format!("Cannot connect to upstream {group} ({connect_host}:{port}): {err}"),
            )));
        }
        Err(_) => {
            return Err(Box::new(openai_error(
                StatusCode::GATEWAY_TIMEOUT,
                "server_error",
                "upstream_timeout",
                format!("Timed out connecting to upstream {group} ({connect_host}:{port})"),
            )));
        }
    };
    let _ = stream.set_nodelay(true);
    let header_timeout = app.openai.effective_response_header_timeout(app);
    let upstream = write_and_read_upstream_head(
        stream,
        &logical_host,
        port,
        &base_path,
        method,
        path_and_query,
        headers,
        body,
        default_json_ct,
        header_timeout,
    )
    .await?;
    Ok((upstream, inflight_guard))
}

pub(super) async fn connect_first_target<'a>(
    app: &App,
    ranked: &[&'a RouteTarget],
    initial_guard: InflightGuard,
) -> Result<
    (
        &'a RouteTarget,
        TcpStream,
        String,
        u16,
        String,
        InflightGuard,
    ),
    Box<Response>,
> {
    let connect_timeout = app.openai.effective_connect_timeout(app);
    let mut last_connect_err: Option<(StatusCode, &'static str, String)> = None;
    let mut active_guard: Option<InflightGuard> = Some(initial_guard);

    for (idx, candidate) in ranked.iter().enumerate() {
        let candidate_guard = if idx == 0 {
            active_guard
                .take()
                .unwrap_or_else(|| app.openai.acquire_inflight(&candidate.group))
        } else {
            let next_guard = app.openai.acquire_inflight(&candidate.group);
            drop(active_guard.take());
            next_guard
        };
        let (logical_host, port, base_path) = match parse_upstream_http_url(&candidate.url) {
            Ok(parts) => parts,
            Err(msg) => {
                last_connect_err = Some((StatusCode::BAD_GATEWAY, "bad_upstream_url", msg));
                active_guard = Some(candidate_guard);
                continue;
            }
        };
        let connect_host = app.openai.resolve_orbit_host(app, &logical_host).await;
        match tokio::time::timeout(
            connect_timeout,
            TcpStream::connect((connect_host.as_str(), port)),
        )
        .await
        {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                return Ok((
                    *candidate,
                    stream,
                    logical_host,
                    port,
                    base_path,
                    candidate_guard,
                ));
            }
            Ok(Err(err)) => {
                last_connect_err = Some((
                    StatusCode::BAD_GATEWAY,
                    "upstream_unreachable",
                    format!(
                        "Cannot connect to upstream {} ({connect_host}:{port}): {err}",
                        candidate.group
                    ),
                ));
                active_guard = Some(candidate_guard);
            }
            Err(_) => {
                last_connect_err = Some((
                    StatusCode::GATEWAY_TIMEOUT,
                    "upstream_timeout",
                    format!(
                        "Timed out connecting to upstream {} ({connect_host}:{port})",
                        candidate.group
                    ),
                ));
                active_guard = Some(candidate_guard);
            }
        }
    }

    let (status, code, msg) = last_connect_err.unwrap_or_else(|| {
        (
            StatusCode::BAD_GATEWAY,
            "upstream_unreachable",
            "No reachable upstream replica".to_owned(),
        )
    });
    Err(Box::new(openai_error(status, "server_error", code, msg)))
}

fn parse_http1_status_line(line: &str) -> Result<StatusCode, &'static str> {
    if line.contains('\r') || line.contains('\n') {
        return Err("Upstream returned malformed HTTP/1.x status line");
    }
    let rest = line
        .strip_prefix("HTTP/1.1 ")
        .or_else(|| line.strip_prefix("HTTP/1.0 "))
        .ok_or("Upstream returned invalid HTTP/1.x version in status line")?;
    let bytes = rest.as_bytes();
    if bytes.len() < 3 || !bytes[..3].iter().all(u8::is_ascii_digit) {
        return Err("Upstream returned malformed HTTP/1.x status code");
    }
    if bytes.len() > 3 && bytes[3] != b' ' {
        return Err("Upstream returned malformed HTTP/1.x status line");
    }
    let code = rest[..3]
        .parse::<u16>()
        .map_err(|_| "Upstream returned malformed HTTP/1.x status code")?;
    let status = StatusCode::from_u16(code)
        .map_err(|_| "Upstream returned out-of-range HTTP status code")?;
    if status == StatusCode::SWITCHING_PROTOCOLS {
        return Err("Upstream attempted forbidden 101 Switching Protocols upgrade");
    }
    Ok(status)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn write_and_read_upstream_head(
    stream: TcpStream,
    host: &str,
    port: u16,
    base_path: &str,
    method: &Method,
    incoming_pq: &str,
    headers: &HeaderMap,
    body: &[u8],
    default_json_ct: bool,
    header_timeout: Duration,
) -> Result<UpstreamHttpResponse, Box<Response>> {
    match tokio::time::timeout(
        header_timeout,
        write_and_read_upstream_head_inner(
            stream,
            host,
            port,
            base_path,
            method,
            incoming_pq,
            headers,
            body,
            default_json_ct,
        ),
    )
    .await
    {
        Ok(res) => res,
        Err(_) => Err(Box::new(openai_error(
            StatusCode::GATEWAY_TIMEOUT,
            "server_error",
            "upstream_timeout",
            format!("Timed out waiting for response headers from upstream ({host}:{port})"),
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
async fn write_and_read_upstream_head_inner(
    mut stream: TcpStream,
    host: &str,
    port: u16,
    base_path: &str,
    method: &Method,
    incoming_pq: &str,
    headers: &HeaderMap,
    body: &[u8],
    default_json_ct: bool,
) -> Result<UpstreamHttpResponse, Box<Response>> {
    let path_and_query = upstream_request_target(base_path, incoming_pq);
    let host_hdr = format_host_header(host, port);

    let mut req_head = format!(
        "{} {} HTTP/1.1\r\nHost: {}\r\n",
        method.as_str(),
        path_and_query,
        host_hdr
    );
    let mut req_headers = headers.clone();
    chaldea_prism::headers::strip_hop_by_hop_headers(&mut req_headers);
    let mut has_ct = false;
    for (k, v) in &req_headers {
        let name = k.as_str();
        if is_hop_by_hop_or_stripped(name) {
            continue;
        }
        let Ok(val) = v.to_str() else { continue };
        let clean_val: String = val.chars().filter(|&c| c != '\r' && c != '\n').collect();
        if name.eq_ignore_ascii_case("content-type") {
            has_ct = true;
        }
        req_head.push_str(&format!("{name}: {clean_val}\r\n"));
    }
    if default_json_ct && !has_ct {
        req_head.push_str("Content-Type: application/json\r\n");
    }
    if !body.is_empty() || matches!(*method, Method::POST | Method::PUT | Method::PATCH) {
        req_head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    req_head.push_str("Connection: close\r\n\r\n");

    if let Err(err) = stream.write_all(req_head.as_bytes()).await {
        return Err(Box::new(openai_error(
            StatusCode::BAD_GATEWAY,
            "server_error",
            "upstream_write_failed",
            format!("Failed writing request headers to upstream: {err}"),
        )));
    }
    if !body.is_empty()
        && let Err(err) = stream.write_all(body).await
    {
        return Err(Box::new(openai_error(
            StatusCode::BAD_GATEWAY,
            "server_error",
            "upstream_write_failed",
            format!("Failed writing request body to upstream: {err}"),
        )));
    }

    // Read only the final upstream response header block before returning so streaming SSE/MP4
    // begins immediately. Per RFC 9110 §15.2, loop past any 1xx informational headers while
    // rejecting 101 Switching Protocols and malformed HTTP/1.x status lines.
    let mut header_buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 4096];
    let mut informational_count = 0usize;
    let (status, is_chunked, content_length, resp_headers) = loop {
        let header_end = loop {
            if let Some(pos) = header_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
            if header_buf.len() >= MAX_UPSTREAM_HEADER_BYTES {
                return Err(Box::new(openai_error(
                    StatusCode::BAD_GATEWAY,
                    "server_error",
                    "upstream_headers_too_large",
                    "Upstream response headers exceeded 64 KiB",
                )));
            }
            match stream.read(&mut tmp).await {
                Ok(0) => {
                    return Err(Box::new(openai_error(
                        StatusCode::BAD_GATEWAY,
                        "server_error",
                        "upstream_closed",
                        "Upstream closed connection before sending response headers",
                    )));
                }
                Ok(n) => header_buf.extend_from_slice(&tmp[..n]),
                Err(err) => {
                    return Err(Box::new(openai_error(
                        StatusCode::BAD_GATEWAY,
                        "server_error",
                        "upstream_read_failed",
                        format!("Failed reading response headers from upstream: {err}"),
                    )));
                }
            }
        };

        let header_str = String::from_utf8_lossy(&header_buf[..header_end]);
        let mut lines = header_str.split("\r\n");
        let first_line = lines.next().unwrap_or("");
        let status = match parse_http1_status_line(first_line) {
            Ok(status) => status,
            Err(reason) => {
                return Err(Box::new(openai_error(
                    StatusCode::BAD_GATEWAY,
                    "server_error",
                    "upstream_protocol_error",
                    reason,
                )));
            }
        };

        if status.is_informational() {
            informational_count += 1;
            if informational_count > MAX_INFORMATIONAL_RESPONSES {
                return Err(Box::new(openai_error(
                    StatusCode::BAD_GATEWAY,
                    "server_error",
                    "upstream_protocol_error",
                    "Upstream sent too many 1xx informational responses",
                )));
            }
            header_buf.drain(..header_end + 4);
            continue;
        }

        let mut is_chunked = false;
        let mut content_length: Option<u64> = None;
        let mut resp_header_map = HeaderMap::new();
        for line in lines {
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            let k_trim = k.trim();
            let v_trim = v.trim();
            if k_trim.eq_ignore_ascii_case("transfer-encoding")
                && v_trim.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
                continue;
            }
            if k_trim.eq_ignore_ascii_case("content-length") {
                if let Ok(n) = v_trim.parse::<u64>() {
                    content_length = Some(n);
                }
                continue;
            }
            if let (Ok(hn), Ok(hv)) = (
                HeaderName::from_bytes(k_trim.as_bytes()),
                HeaderValue::from_str(v_trim),
            ) {
                resp_header_map.append(hn, hv);
            }
        }
        chaldea_prism::headers::strip_hop_by_hop_headers(&mut resp_header_map);
        let resp_headers: Vec<(HeaderName, HeaderValue)> = resp_header_map
            .iter()
            .map(|(hn, hv)| (hn.clone(), hv.clone()))
            .collect();
        header_buf.drain(..header_end + 4);
        break (status, is_chunked, content_length, resp_headers);
    };

    Ok(UpstreamHttpResponse {
        status,
        headers: resp_headers,
        is_chunked,
        content_length,
        leftover: header_buf,
        stream,
    })
}

/// Build the upstream request target for an incoming path. Root-level `/tokenize` (including
/// `/v1/tokenize`, which rewrites to `/tokenize`) and `/rerank` keep any reverse-proxy prefix
/// but drop a trailing `/v1` from the base path, because vLLM/Helios serve them beside `/v1`,
/// not under it. Likewise, when `base_path` ends with `/v1` and `incoming_pq` already starts
/// with `/v1`, strip the shared `/v1` once so `/proxy/v1` + `/v1/rerank` maps to
/// `/proxy/v1/rerank` instead of `/proxy/v1/v1/rerank`.
pub(super) fn upstream_request_target(base_path: &str, incoming_pq: &str) -> String {
    let base_norm = base_path.trim_end_matches('/');
    let (incoming_path, incoming_query) = match incoming_pq.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (incoming_pq, None),
    };
    let clean_path = incoming_path.trim_end_matches('/');
    if matches!(clean_path, "/tokenize" | "/v1/tokenize") {
        let root = base_norm.strip_suffix("/v1").unwrap_or(base_norm);
        return match incoming_query {
            Some(q) => format!("{root}/tokenize?{q}"),
            None => format!("{root}/tokenize"),
        };
    }
    if clean_path == "/rerank" {
        let root = base_norm.strip_suffix("/v1").unwrap_or(base_norm);
        return format!("{root}{incoming_pq}");
    }
    let is_v1_prefixed = incoming_path == "/v1" || incoming_path.starts_with("/v1/");
    if is_v1_prefixed && let Some(root) = base_norm.strip_suffix("/v1") {
        return format!("{root}{incoming_pq}");
    }
    let already_prefixed = incoming_path == base_norm
        || incoming_path
            .strip_prefix(base_norm)
            .is_some_and(|rest| rest.starts_with('/'));
    if !base_norm.is_empty() && !already_prefixed {
        format!("{base_norm}{incoming_pq}")
    } else {
        incoming_pq.to_owned()
    }
}

pub(super) fn stream_upstream_response(
    app: &App,
    group: String,
    upstream: UpstreamHttpResponse,
    inflight_guard: InflightGuard,
) -> Response {
    stream_upstream_response_inner(app, group, Vec::new(), upstream, inflight_guard, |_| {})
}

pub(super) fn stream_upstream_response_with_prefix(
    app: &App,
    group: String,
    prefix: Vec<u8>,
    upstream: UpstreamHttpResponse,
    inflight_guard: InflightGuard,
) -> Response {
    stream_upstream_response_inner(app, group, prefix, upstream, inflight_guard, |_| {})
}

pub(super) fn stream_upstream_response_with_tap<F>(
    app: &App,
    group: String,
    upstream: UpstreamHttpResponse,
    inflight_guard: InflightGuard,
    tap: F,
) -> Response
where
    F: FnMut(&Bytes) + Send + 'static,
{
    stream_upstream_response_inner(app, group, Vec::new(), upstream, inflight_guard, tap)
}

fn stream_upstream_response_inner<F>(
    app: &App,
    group: String,
    prefix: Vec<u8>,
    upstream: UpstreamHttpResponse,
    inflight_guard: InflightGuard,
    mut tap: F,
) -> Response
where
    F: FnMut(&Bytes) + Send + 'static,
{
    use futures_util::StreamExt;

    let mut resp_builder = Response::builder().status(upstream.status);
    for (hn, hv) in upstream.headers {
        resp_builder = resp_builder.header(hn, hv);
    }
    if !upstream.is_chunked
        && let Some(len) = upstream.content_length
    {
        resp_builder = resp_builder.header(header::CONTENT_LENGTH, len.to_string());
    }
    if let Ok(hv) = HeaderValue::from_str(&group) {
        resp_builder = resp_builder.header(chaldea_prism::headers::HEADER_CHALDEA_GROUP, hv);
    }
    if upstream.status.is_server_error() {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
    }

    // Per RFC 9112 §6.3 Rule 1, 204 No Content and 304 Not Modified never carry a message body
    // even when a representation Content-Length header is present.
    if matches!(
        upstream.status,
        StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED
    ) {
        drop(inflight_guard);
        return resp_builder.body(Body::empty()).unwrap_or_else(|_| {
            openai_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "response_build_failed",
                "Failed to build empty upstream response",
            )
        });
    }

    app.openai.active_streams.fetch_add(1, Ordering::Relaxed);
    let guard = ActiveStreamGuard {
        active_streams: app.openai.active_streams.clone(),
        last_activity_ms: app.openai.last_activity_ms.clone(),
        store: app.store.clone(),
        group,
        touch_on_drop: upstream.status.is_success(),
        group_inflight: inflight_guard,
    };
    let errors_total = app.openai.errors_total.clone();
    let prefix_stream = stream::iter(
        (!prefix.is_empty()).then(|| Ok::<Bytes, std::io::Error>(Bytes::from(prefix))),
    );

    let body_stream: Body = if upstream.is_chunked {
        Body::from_stream(
            prefix_stream
                .chain(chunked_body_stream(
                    upstream.stream,
                    upstream.leftover,
                    guard,
                    errors_total,
                ))
                .map(move |item| {
                    if let Ok(ref bytes) = item {
                        tap(bytes);
                    }
                    item
                }),
        )
    } else {
        Body::from_stream(
            prefix_stream
                .chain(raw_body_stream(
                    upstream.stream,
                    upstream.leftover,
                    upstream.content_length,
                    guard,
                    errors_total,
                ))
                .map(move |item| {
                    if let Ok(ref bytes) = item {
                        tap(bytes);
                    }
                    item
                }),
        )
    };

    resp_builder.body(body_stream).unwrap_or_else(|_| {
        openai_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "response_build_failed",
            "Failed to build streaming response",
        )
    })
}

/// Outcome of `try_buffer_upstream_body`: either the entire body fit within `max_bytes`, or
/// buffering stopped non-destructively before exceeding `max_bytes` so the caller can stream
/// `prefix` followed by the remaining `upstream` body intact.
pub(super) enum BufferedOrSpilled {
    Buffered(Vec<u8>),
    Spilled {
        prefix: Vec<u8>,
        upstream: UpstreamHttpResponse,
    },
}

/// Non-destructively attempt to buffer an upstream response body up to `max_bytes` within
/// `timeout`. If the body exceeds `max_bytes` (including chunked or close-delimited responses),
/// stops before allocating beyond `max_bytes` and returns `BufferedOrSpilled::Spilled` with all
/// unread framing intact in `upstream.leftover` so callers can stream without losing bytes.
pub(super) async fn try_buffer_upstream_body(
    upstream: UpstreamHttpResponse,
    max_bytes: usize,
    timeout: Duration,
) -> Result<BufferedOrSpilled, String> {
    tokio::time::timeout(timeout, try_buffer_upstream_body_inner(upstream, max_bytes))
        .await
        .map_err(|_| {
            format!(
                "timed out reading upstream response body after {}s",
                timeout.as_secs().max(1)
            )
        })?
}

fn is_valid_trailer_line(line: &[u8]) -> bool {
    let Some(colon) = line.iter().position(|&b| b == b':') else {
        return false;
    };
    if colon == 0 {
        return false;
    }
    let name_ok = line[..colon].iter().all(|&b| {
        b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'!' | b'#'
                    | b'$'
                    | b'%'
                    | b'&'
                    | b'\''
                    | b'*'
                    | b'+'
                    | b'-'
                    | b'.'
                    | b'^'
                    | b'_'
                    | b'`'
                    | b'|'
                    | b'~'
            )
    });
    let val_ok = !line[colon + 1..]
        .iter()
        .any(|&b| b == b'\r' || b == b'\n' || b == 0);
    name_ok && val_ok
}

async fn consume_chunked_trailers(stream: &mut TcpStream, buf: &mut Vec<u8>) -> Result<(), String> {
    let mut bytes_read = 0usize;
    let mut scratch = [0u8; 4096];
    loop {
        while let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
            bytes_read = bytes_read.saturating_add(pos + 2);
            if bytes_read > MAX_CHUNK_TRAILER_BYTES {
                return Err("upstream chunked trailers exceeded 16 KiB".into());
            }
            if pos == 0 {
                buf.drain(..2);
                return Ok(());
            }
            if !is_valid_trailer_line(&buf[..pos]) {
                return Err("malformed upstream chunked trailer header".into());
            }
            buf.drain(..pos + 2);
        }
        if bytes_read.saturating_add(buf.len()) > MAX_CHUNK_TRAILER_BYTES {
            return Err("upstream chunked trailers exceeded 16 KiB".into());
        }
        let n = stream
            .read(&mut scratch)
            .await
            .map_err(|e| format!("upstream read error: {e}"))?;
        if n == 0 {
            return Err("upstream closed before chunked trailer terminator".into());
        }
        buf.extend_from_slice(&scratch[..n]);
    }
}

async fn try_buffer_upstream_body_inner(
    mut upstream: UpstreamHttpResponse,
    max_bytes: usize,
) -> Result<BufferedOrSpilled, String> {
    if matches!(
        upstream.status,
        StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED
    ) {
        return Ok(BufferedOrSpilled::Buffered(Vec::new()));
    }
    if upstream.is_chunked {
        let mut buf = std::mem::take(&mut upstream.leftover);
        let mut out = Vec::new();
        let mut scratch = [0u8; 4096];
        loop {
            let line_end = loop {
                if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
                    break pos;
                }
                if buf.len() > MAX_CHUNK_LINE_BYTES {
                    return Err("upstream chunk size line exceeded 4 KiB".into());
                }
                let n = upstream
                    .stream
                    .read(&mut scratch)
                    .await
                    .map_err(|e| format!("upstream read error: {e}"))?;
                if n == 0 {
                    return Err("upstream closed before chunked body completed".into());
                }
                buf.extend_from_slice(&scratch[..n]);
            };
            let hex = String::from_utf8_lossy(&buf[..line_end])
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_owned();
            let size = usize::from_str_radix(&hex, 16)
                .map_err(|_| "malformed upstream chunk size".to_owned())?;
            if size == 0 {
                buf.drain(..line_end + 2);
                consume_chunked_trailers(&mut upstream.stream, &mut buf).await?;
                return Ok(BufferedOrSpilled::Buffered(out));
            }
            if out.len().saturating_add(size) > max_bytes {
                // Keep the chunk size line intact in `upstream.leftover` so `chunked_body_stream`
                // resumes cleanly at `Phase::SizeLine` with zero dropped bytes.
                upstream.leftover = buf;
                return Ok(BufferedOrSpilled::Spilled {
                    prefix: out,
                    upstream,
                });
            }
            buf.drain(..line_end + 2);
            while buf.len() < size + 2 {
                let n = upstream
                    .stream
                    .read(&mut scratch)
                    .await
                    .map_err(|e| format!("upstream read error: {e}"))?;
                if n == 0 {
                    return Err("upstream closed mid-chunk".into());
                }
                buf.extend_from_slice(&scratch[..n]);
            }
            if &buf[size..size + 2] != b"\r\n" {
                return Err("malformed chunk terminator".into());
            }
            out.extend_from_slice(&buf[..size]);
            buf.drain(..size + 2);
        }
    }

    if let Some(expected) = upstream.content_length {
        if expected > max_bytes as u64 {
            return Ok(BufferedOrSpilled::Spilled {
                prefix: Vec::new(),
                upstream,
            });
        }
        let target = expected as usize;
        let mut out = std::mem::take(&mut upstream.leftover);
        if out.len() > target {
            out.truncate(target);
            return Ok(BufferedOrSpilled::Buffered(out));
        }
        let mut scratch = [0u8; 4096];
        while out.len() < target {
            let need = (target - out.len()).min(scratch.len());
            let n = upstream
                .stream
                .read(&mut scratch[..need])
                .await
                .map_err(|e| format!("upstream read error: {e}"))?;
            if n == 0 {
                return Err("upstream closed before Content-Length completed".into());
            }
            out.extend_from_slice(&scratch[..n]);
        }
        return Ok(BufferedOrSpilled::Buffered(out));
    }

    let mut out = std::mem::take(&mut upstream.leftover);
    if out.len() > max_bytes {
        upstream.leftover = out.split_off(max_bytes);
        return Ok(BufferedOrSpilled::Spilled {
            prefix: out,
            upstream,
        });
    }
    let mut scratch = [0u8; 4096];
    loop {
        let n = upstream
            .stream
            .read(&mut scratch)
            .await
            .map_err(|e| format!("upstream read error: {e}"))?;
        if n == 0 {
            return Ok(BufferedOrSpilled::Buffered(out));
        }
        if out.len().saturating_add(n) > max_bytes {
            upstream.leftover = scratch[..n].to_vec();
            return Ok(BufferedOrSpilled::Spilled {
                prefix: out,
                upstream,
            });
        }
        out.extend_from_slice(&scratch[..n]);
    }
}

/// Read a bounded upstream JSON body (supporting `Content-Length`, `Transfer-Encoding: chunked`,
/// and close-delimited responses) without risking unbounded memory allocation.
pub(super) async fn read_upstream_body_bounded(
    upstream: UpstreamHttpResponse,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    match try_buffer_upstream_body_inner(upstream, max_bytes).await? {
        BufferedOrSpilled::Buffered(bytes) => Ok(bytes),
        BufferedOrSpilled::Spilled { .. } => {
            Err(format!("upstream body exceeded {max_bytes} bytes"))
        }
    }
}

fn raw_body_stream(
    stream_conn: TcpStream,
    initial: Vec<u8>,
    content_length: Option<u64>,
    guard: ActiveStreamGuard,
    errors_total: Arc<AtomicU64>,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    struct State {
        conn: TcpStream,
        initial: Option<Vec<u8>>,
        remaining: Option<u64>,
        done: bool,
        errors_total: Arc<AtomicU64>,
        _guard: ActiveStreamGuard,
    }
    let state = State {
        conn: stream_conn,
        initial: (!initial.is_empty()).then_some(initial),
        remaining: content_length,
        done: false,
        errors_total,
        _guard: guard,
    };
    stream::unfold(state, |mut st| async move {
        if st.done {
            return None;
        }
        if let Some(mut buf) = st.initial.take() {
            if let Some(rem) = st.remaining.as_mut() {
                let take = (*rem as usize).min(buf.len());
                buf.truncate(take);
                *rem -= take as u64;
            }
            if !buf.is_empty() {
                return Some((Ok(Bytes::from(buf)), st));
            }
        }
        if st.remaining == Some(0) {
            return None;
        }
        let max_read = st
            .remaining
            .map_or(STREAM_CHUNK_BYTES, |r| (r as usize).min(STREAM_CHUNK_BYTES));
        let mut buf = vec![0u8; max_read];
        match st.conn.read(&mut buf).await {
            Ok(0) => {
                st.done = true;
                if st.remaining.is_some_and(|r| r > 0) {
                    st.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Some((
                        Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "upstream closed connection before Content-Length completed",
                        )),
                        st,
                    ));
                }
                None
            }
            Ok(n) => {
                buf.truncate(n);
                if let Some(rem) = st.remaining.as_mut() {
                    *rem = rem.saturating_sub(n as u64);
                }
                Some((Ok(Bytes::from(buf)), st))
            }
            Err(err) => {
                st.done = true;
                st.errors_total.fetch_add(1, Ordering::Relaxed);
                Some((Err(err), st))
            }
        }
    })
}

/// Incremental HTTP/1.1 `Transfer-Encoding: chunked` streaming decoder.
/// Yields payload bytes immediately as they arrive without waiting for full response completion.
fn chunked_body_stream(
    stream_conn: TcpStream,
    initial: Vec<u8>,
    guard: ActiveStreamGuard,
    errors_total: Arc<AtomicU64>,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    enum Phase {
        SizeLine,
        Data(usize),
        TrailingCrlf,
        Trailers { bytes_read: usize },
        Done,
    }
    struct State {
        conn: TcpStream,
        buf: Vec<u8>,
        phase: Phase,
        errors_total: Arc<AtomicU64>,
        _guard: ActiveStreamGuard,
    }
    let state = State {
        conn: stream_conn,
        buf: initial,
        phase: Phase::SizeLine,
        errors_total,
        _guard: guard,
    };
    stream::unfold(state, |mut st| async move {
        let mut scratch = [0u8; STREAM_CHUNK_BYTES];
        loop {
            match st.phase {
                Phase::Done => return None,
                Phase::SizeLine => {
                    if let Some(pos) = st.buf.windows(2).position(|w| w == b"\r\n") {
                        let size_line = String::from_utf8_lossy(&st.buf[..pos]);
                        let hex = size_line.split(';').next().unwrap_or("").trim();
                        let Ok(size) = usize::from_str_radix(hex, 16) else {
                            st.phase = Phase::Done;
                            st.errors_total.fetch_add(1, Ordering::Relaxed);
                            return Some((
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "malformed upstream chunk size",
                                )),
                                st,
                            ));
                        };
                        st.buf.drain(..pos + 2);
                        if size == 0 {
                            st.phase = Phase::Trailers { bytes_read: 0 };
                            continue;
                        }
                        st.phase = Phase::Data(size);
                        continue;
                    }
                    if st.buf.len() > MAX_CHUNK_LINE_BYTES {
                        st.phase = Phase::Done;
                        st.errors_total.fetch_add(1, Ordering::Relaxed);
                        return Some((
                            Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "upstream chunk size line exceeded 4 KiB",
                            )),
                            st,
                        ));
                    }
                }
                Phase::Data(rem) => {
                    if !st.buf.is_empty() {
                        let take = rem.min(st.buf.len());
                        let out: Vec<u8> = st.buf.drain(..take).collect();
                        let next_rem = rem - take;
                        st.phase = if next_rem == 0 {
                            Phase::TrailingCrlf
                        } else {
                            Phase::Data(next_rem)
                        };
                        return Some((Ok(Bytes::from(out)), st));
                    }
                }
                Phase::TrailingCrlf => {
                    if st.buf.len() >= 2 {
                        if &st.buf[..2] != b"\r\n" {
                            st.phase = Phase::Done;
                            st.errors_total.fetch_add(1, Ordering::Relaxed);
                            return Some((
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "malformed chunk terminator (expected CRLF)",
                                )),
                                st,
                            ));
                        }
                        st.buf.drain(..2);
                        st.phase = Phase::SizeLine;
                        continue;
                    }
                }
                Phase::Trailers { ref mut bytes_read } => {
                    while let Some(pos) = st.buf.windows(2).position(|w| w == b"\r\n") {
                        *bytes_read = bytes_read.saturating_add(pos + 2);
                        if *bytes_read > MAX_CHUNK_TRAILER_BYTES {
                            st.phase = Phase::Done;
                            st.errors_total.fetch_add(1, Ordering::Relaxed);
                            return Some((
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "upstream chunked trailers exceeded 16 KiB",
                                )),
                                st,
                            ));
                        }
                        if pos == 0 {
                            st.buf.drain(..2);
                            return None;
                        }
                        if !is_valid_trailer_line(&st.buf[..pos]) {
                            st.phase = Phase::Done;
                            st.errors_total.fetch_add(1, Ordering::Relaxed);
                            return Some((
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "malformed upstream chunked trailer header",
                                )),
                                st,
                            ));
                        }
                        st.buf.drain(..pos + 2);
                    }
                    if bytes_read.saturating_add(st.buf.len()) > MAX_CHUNK_TRAILER_BYTES {
                        st.phase = Phase::Done;
                        st.errors_total.fetch_add(1, Ordering::Relaxed);
                        return Some((
                            Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "upstream chunked trailers exceeded 16 KiB",
                            )),
                            st,
                        ));
                    }
                }
            }
            match st.conn.read(&mut scratch).await {
                Ok(0) => {
                    st.phase = Phase::Done;
                    st.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Some((
                        Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "upstream closed connection before chunked stream terminator",
                        )),
                        st,
                    ));
                }
                Ok(n) => st.buf.extend_from_slice(&scratch[..n]),
                Err(err) => {
                    st.phase = Phase::Done;
                    st.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Some((Err(err), st));
                }
            }
        }
    })
}
