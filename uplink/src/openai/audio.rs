//! `/v1/audio/voices` management and audio-speech endpoint selection.
//!
//! Voice stores belong to a single Helios server (`--audio-voices-dir`), while `/v1/audio/speech`
//! can load-balance across replicas like text inference. Voice routes therefore require exactly
//! one active audio-speech endpoint and fail closed when none or several are serving.

use axum::extract::rejection::BytesRejection;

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

fn select_audio_voice_target(app: &App) -> Result<RouteTarget, Box<Response>> {
    let mut targets = active_audio_speech_targets(app);
    match targets.len() {
        1 => Ok(targets.pop().expect("single target")),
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
                    "/v1/audio/voices requires exactly one active audio-speech endpoint; found {count}: {names}. Stop extra replicas or manage voices directly on the owning server."
                ),
            )))
        }
    }
}

async fn forward_audio_request(
    app: &App,
    target: &RouteTarget,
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
pub(super) async fn list_audio_voices(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();
    let target = match select_audio_voice_target(&app) {
        Ok(target) => target,
        Err(response) => return *response,
    };
    forward_audio_request(
        &app,
        &target,
        Method::GET,
        "/v1/audio/voices",
        &headers,
        &[],
    )
    .await
}

/// `POST /v1/audio/voices`: stream a multipart WAV upload/token through to the active TTS server.
pub(super) async fn create_audio_voice(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    body_res: Result<Bytes, BytesRejection>,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();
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
    let target = match select_audio_voice_target(&app) {
        Ok(target) => target,
        Err(response) => return *response,
    };
    forward_audio_request(
        &app,
        &target,
        Method::POST,
        "/v1/audio/voices",
        &headers,
        body.as_ref(),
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
    path_res: Result<AxumPath<String>, PathRejection>,
    headers: HeaderMap,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();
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
    let target = match select_audio_voice_target(&app) {
        Ok(target) => target,
        Err(response) => return *response,
    };
    let path = format!("/v1/audio/voices/{encoded}");
    forward_audio_request(&app, &target, Method::DELETE, &path, &headers, &[]).await
}

#[cfg(test)]
mod tests {
    use super::encode_voice_path_segment;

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
}
