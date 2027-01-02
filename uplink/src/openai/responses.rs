//! Stateful HTTP `/v1/responses` affinity routing, buffered JSON & SSE response-ID capture,
//! and `GET`/`DELETE /v1/responses/{id}` lifecycle forwarding.

use super::proxy::{
    BufferedOrSpilled, RouteKind, UpstreamHttpResponse, connect_first_target,
    extract_hotswap_caller, rank_active_alias_targets, rank_post_wake_targets, rank_targets,
    send_upstream_http, stream_upstream_response, stream_upstream_response_with_prefix,
    stream_upstream_response_with_tap, strip_headers_for_json_inspect, try_buffer_upstream_body,
    write_and_read_upstream_head,
};
use super::videos::build_buffered_response;
use super::*;

pub(super) const MAX_RESPONSE_AFFINITY_ENTRIES: usize = 1024;
pub(super) const RESPONSE_AFFINITY_TTL: Duration = Duration::from_secs(3600);
const MAX_RESPONSE_INSPECT_BYTES: usize = 16 * 1024 * 1024;
const RESPONSE_JSON_BUFFER_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_SSE_LINE_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug)]
pub(super) struct ResponseAffinityEntry {
    pub(super) group: String,
    pub(super) launch: String,
    pub(super) url: String,
    pub(super) model: String,
    pub(super) recorded_at: Instant,
    pub(super) last_used_at: Instant,
}

/// Bounded, process-local registry mapping Helios response IDs to their owning rank-0 replica.
/// Uses an idle TTL refreshed on lookup/chaining and LRU eviction by `last_used_at`.
/// Never locked across `.await`.
#[derive(Default)]
pub(super) struct ResponseAffinityRegistry {
    entries: Mutex<HashMap<String, ResponseAffinityEntry>>,
}

impl ResponseAffinityRegistry {
    fn prune_expired(map: &mut HashMap<String, ResponseAffinityEntry>, now: Instant) {
        map.retain(|_, v| now.saturating_duration_since(v.last_used_at) < RESPONSE_AFFINITY_TTL);
    }

    pub(super) fn record(
        &self,
        id: String,
        group: String,
        launch: String,
        url: String,
        model: String,
    ) {
        if !is_valid_response_id(&id) {
            return;
        }
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Self::prune_expired(&mut map, now);
        if map.len() >= MAX_RESPONSE_AFFINITY_ENTRIES && !map.contains_key(&id) {
            let victim = map
                .iter()
                .min_by_key(|(_, v)| v.last_used_at)
                .map(|(k, _)| k.clone());
            if let Some(k) = victim {
                map.remove(&k);
            }
        }
        let recorded_at = map.get(&id).map_or(now, |prev| prev.recorded_at);
        map.insert(
            id,
            ResponseAffinityEntry {
                group,
                launch,
                url,
                model,
                recorded_at,
                last_used_at: now,
            },
        );
    }

    pub(super) fn lookup(&self, id: &str) -> Option<ResponseAffinityEntry> {
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let expired = map.get(id).is_some_and(|v| {
            now.saturating_duration_since(v.last_used_at) >= RESPONSE_AFFINITY_TTL
        });
        if expired {
            map.remove(id);
            return None;
        }
        let entry = map.get_mut(id)?;
        entry.last_used_at = now;
        Some(entry.clone())
    }

    pub(super) fn remove(&self, id: &str) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }

    #[cfg(test)]
    pub(super) fn entries_for_test(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, ResponseAffinityEntry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Strict response ID validation (`1..=128` ASCII `[A-Za-z0-9._-]`, rejecting `.`, `..`, `/`,
/// `\`, and control characters) so malformed IDs fail closed with `400 invalid_response_id`.
pub(super) fn is_valid_response_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn extract_valid_response_id_path(
    app: &App,
    path_res: Result<AxumPath<String>, PathRejection>,
) -> Result<String, Box<Response>> {
    match path_res {
        Ok(AxumPath(id)) if is_valid_response_id(&id) => Ok(id),
        _ => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            Err(Box::new(openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_response_id",
                "invalid response id",
            )))
        }
    }
}

fn active_text_targets(targets: &[RouteTarget]) -> Vec<RouteTarget> {
    targets
        .iter()
        .filter(|t| {
            t.model_meta
                .as_ref()
                .is_none_or(ModelMetadata::serves_chat_text)
        })
        .cloned()
        .collect()
}

fn response_not_found(msg: impl Into<String>) -> Response {
    openai_error(
        StatusCode::NOT_FOUND,
        "invalid_request_error",
        "response_not_found",
        msg,
    )
}

fn matches_affinity_replica(target: &RouteTarget, entry: &ResponseAffinityEntry) -> bool {
    target.group == entry.group && target.url == entry.url && target.launch == entry.launch
}

fn resolve_response_owner(app: &App, id: &str) -> Result<RouteTarget, Box<Response>> {
    let targets = collect_targets(app);
    if let Some(entry) = app.openai.responses.lookup(id) {
        let mut matching = targets
            .into_iter()
            .filter(|t| matches_affinity_replica(t, &entry));
        if let Some(live) = matching.next() {
            return Ok(live);
        }
        app.openai.responses.remove(id);
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(response_not_found(format!(
            "Response '{id}' belongs to group '{}', which is no longer serving",
            entry.group
        ))));
    }

    let mut text_targets = active_text_targets(&targets);
    if text_targets.len() == 1 {
        return Ok(text_targets.pop().expect("sole active text replica"));
    }
    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
    let detail = if text_targets.is_empty() {
        format!("Response '{id}' not found (no active text-capable replicas serving)")
    } else {
        format!(
            "Response '{id}' has no recorded replica affinity and {} active text replicas are serving",
            text_targets.len()
        )
    };
    Err(Box::new(response_not_found(detail)))
}

fn response_content_type_mime(headers: &[(HeaderName, HeaderValue)]) -> Option<String> {
    headers
        .iter()
        .find(|(k, _)| k == header::CONTENT_TYPE)
        .and_then(|(_, v)| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .map(|mime| mime.trim().to_ascii_lowercase())
}

fn has_non_identity_content_encoding(headers: &[(HeaderName, HeaderValue)]) -> bool {
    headers
        .iter()
        .filter(|(k, _)| k == header::CONTENT_ENCODING)
        .filter_map(|(_, v)| v.to_str().ok())
        .any(|v| {
            let trimmed = v.trim();
            !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("identity")
        })
}

fn extract_response_id_from_json(body: &[u8]) -> Option<String> {
    let val = serde_json::from_slice::<Value>(body).ok()?;
    let id = val.get("id").and_then(Value::as_str).or_else(|| {
        val.get("response")
            .and_then(|r| r.get("id"))
            .and_then(Value::as_str)
    })?;
    is_valid_response_id(id).then(|| id.to_owned())
}

/// Zero-delay pass-through SSE scanner that inspects each streamed chunk for the first valid
/// `response.id` (from `val["response"]["id"]` or top-level `val["id"]`) and records it in
/// `ResponseAffinityRegistry`. Line buffers are capped at `MAX_SSE_LINE_BYTES` (256 KiB) so
/// oversized delta lines never grow memory.
pub(super) struct SseResponseIdInspector {
    registry: Arc<ResponseAffinityRegistry>,
    group: String,
    launch: String,
    url: String,
    model: String,
    line_buf: Vec<u8>,
    discard_line: bool,
    captured: bool,
}

impl SseResponseIdInspector {
    pub(super) fn new(
        registry: Arc<ResponseAffinityRegistry>,
        group: String,
        launch: String,
        url: String,
        model: String,
    ) -> Self {
        Self {
            registry,
            group,
            launch,
            url,
            model,
            line_buf: Vec::new(),
            discard_line: false,
            captured: false,
        }
    }

    pub(super) fn feed(&mut self, mut chunk: &[u8]) {
        if self.captured || chunk.is_empty() {
            return;
        }
        while !chunk.is_empty() {
            if let Some(nl) = chunk.iter().position(|&b| b == b'\n') {
                let piece = &chunk[..nl];
                chunk = &chunk[nl + 1..];
                if self.discard_line {
                    self.discard_line = false;
                    self.line_buf.clear();
                    continue;
                }
                if self.line_buf.len().saturating_add(piece.len()) <= MAX_SSE_LINE_BYTES {
                    self.line_buf.extend_from_slice(piece);
                    self.process_line();
                }
                self.line_buf.clear();
                if self.captured {
                    self.line_buf.shrink_to_fit();
                    return;
                }
            } else {
                if !self.discard_line {
                    if self.line_buf.len().saturating_add(chunk.len()) > MAX_SSE_LINE_BYTES {
                        self.discard_line = true;
                        self.line_buf.clear();
                    } else {
                        self.line_buf.extend_from_slice(chunk);
                    }
                }
                break;
            }
        }
    }

    fn process_line(&mut self) {
        let line = self
            .line_buf
            .strip_suffix(b"\r")
            .unwrap_or(self.line_buf.as_slice());
        let Some(rest) = line.strip_prefix(b"data:") else {
            return;
        };
        let payload = rest.strip_prefix(b" ").unwrap_or(rest);
        if payload.is_empty() || payload == b"[DONE]" {
            return;
        }
        let Ok(val) = serde_json::from_slice::<Value>(payload) else {
            return;
        };
        let id = val
            .get("response")
            .and_then(|r| r.get("id"))
            .and_then(Value::as_str)
            .or_else(|| val.get("id").and_then(Value::as_str));
        if let Some(id) = id
            && is_valid_response_id(id)
        {
            self.registry.record(
                id.to_owned(),
                self.group.clone(),
                self.launch.clone(),
                self.url.clone(),
                self.model.clone(),
            );
            self.captured = true;
        }
    }
}

impl Drop for SseResponseIdInspector {
    fn drop(&mut self) {
        if !self.captured && !self.discard_line && !self.line_buf.is_empty() {
            self.process_line();
        }
    }
}

/// `POST /v1/responses`: stateful OpenAI Responses proxy with `previous_response_id` replica
/// pinning, model-less chaining, buffered JSON + SSE response-ID capture, hotswap, and
/// opt-in wake-before-routing.
pub(super) async fn create_response(
    State(app): State<Arc<App>>,
    extensions: axum::http::Extensions,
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

    let mut parsed: Value = match serde_json::from_slice::<Value>(&body) {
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

    let previous_response_id: Option<String> = match parsed.get("previous_response_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => {
            if !is_valid_response_id(s) {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "invalid_response_id",
                    "invalid previous_response_id",
                );
            }
            Some(s.clone())
        }
        Some(_) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_response_id",
                "previous_response_id must be a string",
            );
        }
    };

    let explicit_model = parsed
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let is_active_alias = explicit_model.as_deref().is_some_and(|m| {
        app.config
            .openai
            .effective_active_model_alias()
            .is_some_and(|alias| alias == m)
    });

    let policy = resolve_policy_warm(&app).await;
    let mut targets = collect_targets(&app);

    let ranked_owned: Vec<RouteTarget> = if let Some(prev_id) = previous_response_id {
        if let Some(entry) = app.openai.responses.lookup(&prev_id) {
            let replica_targets: Vec<RouteTarget> = targets
                .iter()
                .filter(|t| matches_affinity_replica(t, &entry))
                .cloned()
                .collect();
            let Some(default_owner) = replica_targets
                .iter()
                .find(|t| t.model == entry.model)
                .or_else(|| replica_targets.first())
                .cloned()
            else {
                app.openai.responses.remove(&prev_id);
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return response_not_found(format!(
                    "Previous response '{prev_id}' belongs to group '{}', which is no longer serving",
                    entry.group
                ));
            };

            let owner = if let Some(ref req_model) = explicit_model
                && !is_active_alias
            {
                let alias_matches_owner = policy
                    .as_ref()
                    .and_then(|p| p.alias_target(req_model))
                    .is_some_and(|mapped| mapped == default_owner.group);
                if let Some(exact) = replica_targets.iter().find(|t| t.model == *req_model) {
                    exact.clone()
                } else if req_model == &default_owner.group || alias_matches_owner {
                    default_owner
                } else {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "model_mismatch",
                        format!(
                            "Previous response '{prev_id}' belongs to model '{}' (group '{}'), not '{req_model}'",
                            default_owner.model, default_owner.group
                        ),
                    );
                }
            } else {
                default_owner
            };

            let owner = if owner.sleeping && app.config.openai.hotswap.wake_sleeping_groups {
                let preferred_model = owner.model.clone();
                let caller = extract_hotswap_caller(&extensions, &headers, &uri);
                if let Err(err_resp) = ensure_group_awake(&app, &owner.group, caller).await {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return *err_resp;
                }
                let refreshed: Vec<RouteTarget> = collect_targets(&app)
                    .into_iter()
                    .filter(|t| matches_affinity_replica(t, &entry))
                    .collect();
                match refreshed
                    .iter()
                    .find(|t| t.model == preferred_model)
                    .or_else(|| refreshed.first())
                    .cloned()
                {
                    Some(live) => live,
                    None => {
                        app.openai.responses.remove(&prev_id);
                        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                        return response_not_found(format!(
                            "Previous response '{prev_id}' belongs to group '{}', which is no longer serving",
                            entry.group
                        ));
                    }
                }
            } else {
                owner
            };

            vec![owner]
        } else {
            // No affinity entry (e.g. Uplink restarted or response created directly on rank 0).
            let candidate: Option<RouteTarget> = if let Some(ref req_model) = explicit_model
                && !is_active_alias
            {
                let mapped_group = policy
                    .as_ref()
                    .and_then(|p| p.alias_target(req_model))
                    .map(str::to_owned);
                let matching = rank_targets(
                    &targets,
                    req_model,
                    mapped_group.as_deref(),
                    &app.openai.rr_counter,
                );
                if matching.len() == 1 {
                    Some(matching[0].clone())
                } else {
                    None
                }
            } else {
                let mut text_targets = active_text_targets(&targets);
                if text_targets.len() == 1 {
                    text_targets.pop()
                } else {
                    None
                }
            };

            let Some(mut target) = candidate else {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return response_not_found(format!(
                    "Previous response '{prev_id}' was not found (no recorded affinity and cannot unambiguously resolve a sole active replica)"
                ));
            };

            if target.sleeping && app.config.openai.hotswap.wake_sleeping_groups {
                let wake_group = target.group.clone();
                let wake_url = target.url.clone();
                let wake_launch = target.launch.clone();
                let caller = extract_hotswap_caller(&extensions, &headers, &uri);
                if let Err(err_resp) = ensure_group_awake(&app, &wake_group, caller).await {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return *err_resp;
                }
                let refreshed = collect_targets(&app);
                target = match refreshed
                    .into_iter()
                    .find(|t| t.group == wake_group && t.url == wake_url && t.launch == wake_launch)
                {
                    Some(live) => live,
                    None => {
                        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                        return response_not_found(format!(
                            "Previous response '{prev_id}' target group '{wake_group}' is no longer serving"
                        ));
                    }
                };
            }
            vec![target]
        }
    } else {
        let Some(requested_model) = explicit_model.clone() else {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "missing_model",
                "Request body must include a non-empty 'model' field",
            );
        };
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
            ranked = rank_active_alias_targets(&targets, RouteKind::Chat, &app.openai.rr_counter);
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

        if app.config.openai.hotswap.wake_sleeping_groups && ranked[0].sleeping {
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
                    RouteKind::Chat,
                    &wake_group,
                );
                if ranked.is_empty() {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "server_error",
                        "model_not_loaded",
                        format!(
                            "Group '{wake_group}' is no longer serving after wake; retry shortly"
                        ),
                    );
                }
                if ranked[0].group == wake_group {
                    break;
                }
            }
        }
        ranked.into_iter().cloned().collect()
    };

    let initial_guard = app.openai.acquire_inflight(&ranked_owned[0].group);
    let ranked_refs: Vec<&RouteTarget> = ranked_owned.iter().collect();
    let (target, stream, logical_host, port, base_path, inflight_guard) =
        match connect_first_target(&app, &ranked_refs, initial_guard).await {
            Ok(conn) => conn,
            Err(err_resp) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
        };
    app.store.touch_group_activity(&target.group);

    // Rewrite `model` whenever an explicit model was supplied that differs from the target's
    // served model ID (e.g. `active_model_alias`, group alias, or `model_map` alias). Preserve
    // omitted `model` verbatim for model-less `previous_response_id` chaining.
    let forward_body: Bytes = if explicit_model.as_deref().is_some_and(|m| m != target.model) {
        if let Some(obj) = parsed.as_object_mut() {
            obj.insert("model".into(), json!(target.model));
        }
        Bytes::from(parsed.to_string())
    } else {
        body
    };

    let incoming_pq = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/v1/responses");
    let forward_headers = strip_headers_for_json_inspect(&headers);
    let header_timeout = app.openai.effective_response_header_timeout(&app);

    let upstream = match write_and_read_upstream_head(
        stream,
        &logical_host,
        port,
        &base_path,
        &Method::POST,
        incoming_pq,
        &forward_headers,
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

    if !upstream.status.is_success() {
        return stream_upstream_response(&app, target.group.clone(), upstream, inflight_guard);
    }

    let mime = response_content_type_mime(&upstream.headers);
    if mime.as_deref() == Some("text/event-stream")
        && !has_non_identity_content_encoding(&upstream.headers)
    {
        let mut inspector = SseResponseIdInspector::new(
            app.openai.responses.clone(),
            target.group.clone(),
            target.launch.clone(),
            target.url.clone(),
            target.model.clone(),
        );
        return stream_upstream_response_with_tap(
            &app,
            target.group.clone(),
            upstream,
            inflight_guard,
            move |chunk| inspector.feed(chunk),
        );
    }

    if mime.as_deref() == Some("application/json")
        && !has_non_identity_content_encoding(&upstream.headers)
    {
        return finish_create_response_json(
            &app,
            target,
            upstream,
            inflight_guard,
            MAX_RESPONSE_INSPECT_BYTES,
        )
        .await;
    }

    stream_upstream_response(&app, target.group.clone(), upstream, inflight_guard)
}

pub(super) async fn finish_create_response_json(
    app: &App,
    target: &RouteTarget,
    upstream: UpstreamHttpResponse,
    inflight_guard: InflightGuard,
    max_inspect_bytes: usize,
) -> Response {
    let status = upstream.status;
    let resp_headers = upstream.headers.clone();
    match try_buffer_upstream_body(upstream, max_inspect_bytes, RESPONSE_JSON_BUFFER_TIMEOUT).await
    {
        Ok(BufferedOrSpilled::Buffered(bytes)) => {
            if let Some(id) = extract_response_id_from_json(&bytes) {
                app.openai.responses.record(
                    id,
                    target.group.clone(),
                    target.launch.clone(),
                    target.url.clone(),
                    target.model.clone(),
                );
            }
            app.openai.touch_activity();
            app.store.touch_group_activity(&target.group);
            drop(inflight_guard);
            build_buffered_response(status, resp_headers, &target.group, bytes)
        }
        Ok(BufferedOrSpilled::Spilled { prefix, upstream }) => {
            stream_upstream_response_with_prefix(
                app,
                target.group.clone(),
                prefix,
                upstream,
                inflight_guard,
            )
        }
        Err(msg) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "upstream_read_failed",
                msg,
            )
        }
    }
}

async fn forward_response_by_id(
    app: Arc<App>,
    extensions: axum::http::Extensions,
    uri: axum::http::Uri,
    method: Method,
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

    let id = match extract_valid_response_id_path(&app, path_res) {
        Ok(id) => id,
        Err(resp) => return *resp,
    };

    let mut target = match resolve_response_owner(&app, &id) {
        Ok(target) => target,
        Err(resp) => return *resp,
    };

    if target.sleeping && app.config.openai.hotswap.wake_sleeping_groups {
        let wake_group = target.group.clone();
        let wake_url = target.url.clone();
        let wake_launch = target.launch.clone();
        let caller = extract_hotswap_caller(&extensions, &headers, &uri);
        if let Err(err_resp) = ensure_group_awake(&app, &wake_group, caller).await {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return *err_resp;
        }
        target = match collect_targets(&app)
            .into_iter()
            .find(|t| t.group == wake_group && t.url == wake_url && t.launch == wake_launch)
        {
            Some(live) => live,
            None => {
                app.openai.responses.remove(&id);
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return response_not_found(format!(
                    "Response '{id}' belongs to group '{wake_group}', which is no longer serving"
                ));
            }
        };
    }

    let inflight_guard = app.openai.acquire_inflight(&target.group);
    let pq = match uri.query() {
        Some(q) if !q.is_empty() => format!("/v1/responses/{id}?{q}"),
        _ => format!("/v1/responses/{id}"),
    };
    app.store.touch_group_activity(&target.group);
    match send_upstream_http(
        &app,
        &target.url,
        &target.group,
        &method,
        &pq,
        &headers,
        &[],
        false,
        inflight_guard,
    )
    .await
    {
        Ok((upstream, inflight_guard)) => {
            if method == Method::DELETE
                && (upstream.status.is_success() || upstream.status == StatusCode::NOT_FOUND)
            {
                app.openai.responses.remove(&id);
            }
            stream_upstream_response(&app, target.group.clone(), upstream, inflight_guard)
        }
        Err(resp) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            *resp
        }
    }
}

/// `GET /v1/responses/{id}`: retrieve a stored response from its owning rank-0 replica.
pub(super) async fn retrieve_response(
    State(app): State<Arc<App>>,
    extensions: axum::http::Extensions,
    uri: axum::http::Uri,
    path_res: Result<AxumPath<String>, PathRejection>,
    headers: HeaderMap,
) -> Response {
    forward_response_by_id(app, extensions, uri, Method::GET, path_res, headers).await
}

/// `DELETE /v1/responses/{id}`: delete a stored response on its owning rank-0 replica and prune
/// its affinity entry on `2xx`.
pub(super) async fn delete_response(
    State(app): State<Arc<App>>,
    extensions: axum::http::Extensions,
    uri: axum::http::Uri,
    path_res: Result<AxumPath<String>, PathRejection>,
    headers: HeaderMap,
) -> Response {
    forward_response_by_id(app, extensions, uri, Method::DELETE, path_res, headers).await
}
