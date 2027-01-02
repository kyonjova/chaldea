//! `/v1/audio/voices` management and audio-speech endpoint selection.
//!
//! Voice stores belong to a single Helios server (`--audio-voices-dir`), while `/v1/audio/speech`
//! can load-balance across replicas like text inference. When multiple audio-speech endpoints are
//! active, callers select the owning endpoint via `?model=<model-or-group>`, the
//! `X-Chaldea-Model` header, or (on multipart `POST /v1/audio/voices`) a `model` form field;
//! omitted selectors keep the single-endpoint fail-closed behavior.

use axum::extract::rejection::BytesRejection;
use chaldea_prism::multipart::{
    extract_multipart_boundary_from_headers, scan_multipart_field, strip_multipart_field_parts,
};

use super::proxy::{send_upstream_http, stream_upstream_response};
use super::*;

fn active_audio_speech_targets(app: &App) -> Vec<RouteTarget> {
    collect_targets(app)
        .into_iter()
        .filter(|target| {
            target
                .model_meta
                .as_ref()
                .is_some_and(ModelMetadata::produces_audio_speech)
        })
        .collect()
}

fn percent_decode_query_component(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (hi, lo) {
                    out.push(((h << 4) | l) as u8);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Extract `?model=<selector>` from the incoming URI and return `(selector, stripped_query)`,
/// preserving all other query parameters in original order so Helios never sees Chaldea's
/// routing parameter.
fn extract_and_strip_model_query(uri: &axum::http::Uri) -> (Option<String>, Option<String>) {
    let Some(query) = uri.query() else {
        return (None, None);
    };
    let mut selector: Option<String> = None;
    let mut kept: Vec<&str> = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, Some(v)),
            None => (pair, None),
        };
        if k == "model" {
            if selector.is_none()
                && let Some(raw_val) = v
            {
                let decoded = percent_decode_query_component(raw_val);
                let trimmed = decoded.trim();
                if !trimmed.is_empty() {
                    selector = Some(trimmed.to_owned());
                }
            }
            continue;
        }
        kept.push(pair);
    }
    let remaining = (!kept.is_empty()).then(|| kept.join("&"));
    (selector, remaining)
}

fn extract_header_model_selector(headers: &HeaderMap) -> Option<String> {
    headers
        .get(chaldea_prism::headers::HEADER_CHALDEA_MODEL)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn format_path_with_query(base_path: &str, query: Option<&str>) -> String {
    match query {
        Some(q) if !q.is_empty() => format!("{base_path}?{q}"),
        _ => base_path.to_owned(),
    }
}

async fn select_audio_voice_target(
    app: &App,
    selector: Option<&str>,
) -> Result<(RouteTarget, InflightGuard), Box<Response>> {
    let sel = selector.map(str::trim).filter(|s| !s.is_empty());
    let policy = if sel.is_some() {
        resolve_policy_warm(app).await
    } else {
        None
    };
    let mut targets = active_audio_speech_targets(app);
    let Some(sel) = sel else {
        return match targets.len() {
            1 => {
                let target = targets.pop().expect("single target");
                let guard = app.openai.acquire_inflight(&target.group);
                Ok((target, guard))
            }
            0 => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                Err(Box::new(openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "missing_model",
                    "No active audio-speech model is served; start a TTS-capable group before using /v1/audio/voices",
                )))
            }
            count => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                let names = targets
                    .iter()
                    .map(|target| format!("{} ({})", target.model, target.group))
                    .collect::<Vec<_>>()
                    .join(", ");
                Err(Box::new(openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "ambiguous_model",
                    format!(
                        "/v1/audio/voices requires exactly one active audio-speech endpoint; found {count}: {names}. Pass ?model=<model-or-group> or X-Chaldea-Model header to select an endpoint."
                    ),
                )))
            }
        };
    };

    let is_active_alias = app
        .config
        .openai
        .effective_active_model_alias()
        .is_some_and(|alias| alias == sel);
    if is_active_alias {
        return match targets.len() {
            1 => {
                let target = targets.pop().expect("single target");
                let guard = app.openai.acquire_inflight(&target.group);
                Ok((target, guard))
            }
            0 => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                Err(Box::new(openai_error(
                    StatusCode::NOT_FOUND,
                    "invalid_request_error",
                    "model_not_found",
                    format!(
                        "Audio-speech model '{sel}' is not currently served (no active audio-speech endpoints)"
                    ),
                )))
            }
            count => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                let groups = targets
                    .iter()
                    .map(|t| t.group.as_str())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>()
                    .join(", ");
                Err(Box::new(openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "ambiguous_model",
                    format!(
                        "Active model alias '{sel}' matches {count} active audio-speech endpoints (groups: {groups}); specify a group name via ?model=<group> or X-Chaldea-Model"
                    ),
                )))
            }
        };
    }

    let mut matches: Vec<RouteTarget> =
        targets.iter().filter(|t| t.model == sel).cloned().collect();
    if matches.is_empty() {
        matches = targets.iter().filter(|t| t.group == sel).cloned().collect();
    }
    if matches.is_empty()
        && let Some(mapped_group) = policy.as_ref().and_then(|p| p.alias_target(sel))
    {
        matches = targets
            .iter()
            .filter(|t| t.group == mapped_group)
            .cloned()
            .collect();
    }

    match matches.len() {
        1 => {
            let target = matches.pop().expect("single match");
            let guard = app.openai.acquire_inflight(&target.group);
            Ok((target, guard))
        }
        0 => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            let detail = if targets.is_empty() {
                format!(
                    "Audio-speech model '{sel}' is not currently served (no active audio-speech endpoints)"
                )
            } else {
                let names = targets
                    .iter()
                    .map(|target| format!("{} ({})", target.model, target.group))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "Audio-speech model '{sel}' is not currently served; active audio-speech endpoints: {names}"
                )
            };
            Err(Box::new(openai_error(
                StatusCode::NOT_FOUND,
                "invalid_request_error",
                "model_not_found",
                detail,
            )))
        }
        count => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            let groups = matches
                .iter()
                .map(|t| t.group.as_str())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>()
                .join(", ");
            Err(Box::new(openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "ambiguous_model",
                format!(
                    "Multiple audio-speech endpoints ({count}) match '{sel}' (groups: {groups}); target a specific replica by group name via ?model=<group> or X-Chaldea-Model"
                ),
            )))
        }
    }
}

async fn forward_audio_request(
    app: &App,
    target: &RouteTarget,
    inflight_guard: InflightGuard,
    method: Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    app.store.touch_group_activity(&target.group);
    match send_upstream_http(
        app,
        &target.url,
        &target.group,
        &method,
        path_and_query,
        headers,
        body,
        false,
        inflight_guard,
    )
    .await
    {
        Ok((upstream, inflight_guard)) => {
            stream_upstream_response(app, target.group.clone(), upstream, inflight_guard)
        }
        Err(response) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            *response
        }
    }
}

/// `GET /v1/audio/voices`: list registered reference voices and speech capabilities.
pub(super) async fn list_audio_voices(
    State(app): State<Arc<App>>,
    uri: axum::http::Uri,
    headers: HeaderMap,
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
    let (query_sel, stripped_query) = extract_and_strip_model_query(&uri);
    let selector = query_sel.or_else(|| extract_header_model_selector(&headers));
    let (target, inflight_guard) = match select_audio_voice_target(&app, selector.as_deref()).await
    {
        Ok(pair) => pair,
        Err(response) => return *response,
    };
    let pq = format_path_with_query("/v1/audio/voices", stripped_query.as_deref());
    forward_audio_request(
        &app,
        &target,
        inflight_guard,
        Method::GET,
        &pq,
        &headers,
        &[],
    )
    .await
}

/// `POST /v1/audio/voices`: forwards a multipart WAV upload/token to the selected TTS server,
/// stripping any Chaldea routing `model` multipart part before forwarding upstream.
pub(super) async fn create_audio_voice(
    State(app): State<Arc<App>>,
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
        Ok(body) => body,
        Err(rejection) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            let code = if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
                "payload_too_large"
            } else {
                "invalid_body"
            };
            return openai_error(
                rejection.status(),
                "invalid_request_error",
                code,
                rejection.body_text(),
            );
        }
    };
    let (query_sel, stripped_query) = extract_and_strip_model_query(&uri);
    let mut selector = query_sel.or_else(|| extract_header_model_selector(&headers));
    let mut forward_body = body;
    if is_multipart_form_data(&headers) {
        let Some(boundary) = extract_multipart_boundary_from_headers(&headers) else {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_multipart",
                "multipart/form-data Content-Type must include a valid boundary parameter",
            );
        };
        let body_for_scan = forward_body.clone();
        match tokio::task::spawn_blocking(move || {
            let scan = scan_multipart_field(&body_for_scan, &boundary, "model")?;
            let stripped = if !scan.part_ranges.is_empty() {
                Some(strip_multipart_field_parts(&body_for_scan, &scan)?)
            } else {
                None
            };
            Ok::<_, chaldea_prism::multipart::MultipartError>((scan.model, stripped))
        })
        .await
        {
            Ok(Ok((found_model, stripped))) => {
                if selector.is_none() {
                    selector = found_model;
                }
                if let Some(rewritten) = stripped {
                    forward_body = Bytes::from(rewritten);
                }
            }
            Ok(Err(err)) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "invalid_multipart",
                    err.into_field_message("model"),
                );
            }
            Err(err) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "server_error",
                    "multipart_scan_failed",
                    format!("Failed to inspect multipart request body: {err}"),
                );
            }
        }
    }
    let (target, inflight_guard) = match select_audio_voice_target(&app, selector.as_deref()).await
    {
        Ok(pair) => pair,
        Err(response) => return *response,
    };
    let pq = format_path_with_query("/v1/audio/voices", stripped_query.as_deref());
    forward_audio_request(
        &app,
        &target,
        inflight_guard,
        Method::POST,
        &pq,
        &headers,
        forward_body.as_ref(),
    )
    .await
}

/// Validate and percent-encode a voice ID/name as one URL path segment.
fn encode_voice_path_segment(raw: &str) -> Option<String> {
    if raw.is_empty()
        || raw.len() > 256
        || raw == "."
        || raw == ".."
        || raw.contains('/')
        || raw.contains('\\')
        || raw.chars().any(char::is_control)
    {
        return None;
    }
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    Some(out)
}

/// `DELETE /v1/audio/voices/{id}`: delete a voice by ID or name.
pub(super) async fn delete_audio_voice(
    State(app): State<Arc<App>>,
    uri: axum::http::Uri,
    path_res: Result<AxumPath<String>, PathRejection>,
    headers: HeaderMap,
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
    let encoded = match path_res
        .ok()
        .and_then(|AxumPath(voice_id)| encode_voice_path_segment(&voice_id))
    {
        Some(encoded) => encoded,
        None => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_voice_id",
                "invalid voice id",
            );
        }
    };
    let (query_sel, stripped_query) = extract_and_strip_model_query(&uri);
    let selector = query_sel.or_else(|| extract_header_model_selector(&headers));
    let (target, inflight_guard) = match select_audio_voice_target(&app, selector.as_deref()).await
    {
        Ok(pair) => pair,
        Err(response) => return *response,
    };
    let base_path = format!("/v1/audio/voices/{encoded}");
    let pq = format_path_with_query(&base_path, stripped_query.as_deref());
    forward_audio_request(
        &app,
        &target,
        inflight_guard,
        Method::DELETE,
        &pq,
        &headers,
        &[],
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::{encode_voice_path_segment, extract_and_strip_model_query};

    #[test]
    fn voice_path_segment_encodes_names_and_rejects_traversal() {
        assert_eq!(
            encode_voice_path_segment("narrator").as_deref(),
            Some("narrator")
        );
        assert_eq!(encode_voice_path_segment("My Voice/1").as_deref(), None);
        assert_eq!(
            encode_voice_path_segment("My Voice").as_deref(),
            Some("My%20Voice")
        );
        assert_eq!(encode_voice_path_segment("..").as_deref(), None);
        assert_eq!(
            encode_voice_path_segment("a%2Fb").as_deref(),
            Some("a%252Fb")
        );
        assert_eq!(encode_voice_path_segment("").as_deref(), None);
    }

    #[test]
    fn query_model_selector_is_decoded_and_stripped_while_preserving_other_params() {
        let uri: axum::http::Uri = "/v1/audio/voices?lang=en&model=Qwen%2FQwen3-TTS&limit=10"
            .parse()
            .unwrap();
        let (sel, rem) = extract_and_strip_model_query(&uri);
        assert_eq!(sel.as_deref(), Some("Qwen/Qwen3-TTS"));
        assert_eq!(rem.as_deref(), Some("lang=en&limit=10"));

        let only_model: axum::http::Uri = "/v1/audio/voices?model=tts-b".parse().unwrap();
        let (sel, rem) = extract_and_strip_model_query(&only_model);
        assert_eq!(sel.as_deref(), Some("tts-b"));
        assert_eq!(rem, None);

        let no_query: axum::http::Uri = "/v1/audio/voices".parse().unwrap();
        assert_eq!(extract_and_strip_model_query(&no_query), (None, None));
    }
}
