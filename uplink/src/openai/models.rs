use super::*;

fn configured_keys(cfg: &OpenAiRouterConfig) -> Vec<String> {
    let mut keys: Vec<String> = cfg
        .api_keys
        .iter()
        .map(|k| k.trim())
        .filter(|k| !k.is_empty())
        .map(str::to_owned)
        .collect();
    if let Some(var) = cfg
        .api_key_env
        .as_deref()
        .map(str::trim)
        .filter(|s| crate::util::is_valid_env_var_name(s))
        && let Ok(val) = std::env::var(var)
    {
        let trimmed = val.trim();
        if !trimmed.is_empty() && !keys.iter().any(|k| k == trimmed) {
            keys.push(trimmed.to_owned());
        }
    }
    keys
}

pub fn configured_key_count(cfg: &OpenAiRouterConfig) -> usize {
    configured_keys(cfg).len()
}

fn constant_time_str_eq(a: &str, b: &str) -> bool {
    let da = Sha256::digest(a.as_bytes());
    let db = Sha256::digest(b.as_bytes());
    let mut diff = 0u8;
    for (x, y) in da.iter().zip(db.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn constant_time_key_matches(presented: &str, valid_keys: &[String]) -> bool {
    let mut matched = false;
    for candidate in valid_keys {
        if constant_time_str_eq(presented, candidate) {
            matched = true;
        }
    }
    matched
}

/// Extract a single consistent credential from `Authorization: Bearer` and/or `x-api-key`
/// headers, failing closed (`None`) on any malformed header or mismatch across presented
/// credential headers (matching HyperFlare v0.8.0 `#1384`).
pub(super) fn extract_consistent_api_key(headers: &HeaderMap) -> Option<&str> {
    let mut token: Option<&str> = None;

    for auth_val in headers.get_all(header::AUTHORIZATION) {
        let raw = auth_val.to_str().ok()?.trim();
        let (scheme, tok) = raw.split_once(|c: char| c.is_ascii_whitespace())?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        let tok = tok.trim();
        if tok.is_empty() {
            return None;
        }
        if let Some(prev) = token {
            if !constant_time_str_eq(prev, tok) {
                return None;
            }
        } else {
            token = Some(tok);
        }
    }

    for key_val in headers.get_all("x-api-key") {
        let tok = key_val.to_str().ok()?.trim();
        if tok.is_empty() {
            return None;
        }
        if let Some(prev) = token {
            if !constant_time_str_eq(prev, tok) {
                return None;
            }
        } else {
            token = Some(tok);
        }
    }

    token
}

pub(super) fn openai_error(
    status: StatusCode,
    err_type: &str,
    code: &str,
    message: impl Into<String>,
) -> Response {
    let body = json!({
        "error": {
            "message": message.into(),
            "type": err_type,
            "code": code,
        }
    })
    .to_string();
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

pub(super) async fn authorize_openai(
    State(app): State<Arc<App>>,
    request: Request,
    next: Next,
) -> Response {
    let cfg = &app.config.openai;
    if !cfg.require_auth {
        return next.run(request).await;
    }
    let grpc = is_grpc_request(&request);
    let valid_keys = configured_keys(cfg);
    if valid_keys.is_empty() {
        if grpc {
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                "OpenAI router requires authentication ([openai].require_auth = true) but no api_keys or api_key_env is configured",
            );
        }
        return openai_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "openai_auth_unconfigured",
            "OpenAI router requires authentication ([openai].require_auth = true) but no api_keys or api_key_env is configured",
        );
    }
    let presented = extract_consistent_api_key(request.headers());
    if let Some(tok) = presented
        && constant_time_key_matches(tok, &valid_keys)
    {
        return next.run(request).await;
    }
    if grpc {
        return grpc_error_response(
            GRPC_STATUS_UNAUTHENTICATED,
            "Invalid or missing API key for Chaldea OpenAI router",
        );
    }
    let mut resp = openai_error(
        StatusCode::UNAUTHORIZED,
        "authentication_error",
        "invalid_api_key",
        "Invalid or missing API key for Chaldea OpenAI router",
    );
    resp.headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    resp
}

pub(super) async fn health(State(app): State<Arc<App>>) -> Response {
    let targets = collect_targets(&app);
    let unique_models: std::collections::BTreeSet<&str> =
        targets.iter().map(|t| t.model.as_str()).collect();
    let body = json!({
        "status": "ok",
        "models": unique_models.len(),
        "endpoints": targets.len(),
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// Pick the most informative `ModelMetadata` across replicas deterministically so rolling updates
/// or replica group-name ordering never flip advertised capabilities.
fn select_canonical_meta<'a>(list: &[&'a RouteTarget]) -> Option<&'a ModelMetadata> {
    list.iter()
        .filter_map(|t| t.model_meta.as_ref())
        .max_by_key(|m| {
            let has_explicit_mod = usize::from(
                m.modality.is_some()
                    || !m.input_modalities.is_empty()
                    || !m.output_modalities.is_empty(),
            );
            (
                has_explicit_mod,
                usize::from(m.produces_media()),
                usize::from(m.serves_embeddings() || m.serves_rerank()),
                m.supported_endpoints().len(),
                m.resolutions.len() + m.video_variants.len(),
                usize::from(m.image_editing || m.video_i2v),
                usize::from(m.steps.is_some()),
                usize::from(m.max_model_len.is_some()),
            )
        })
}

fn attach_meta_fields(obj: &mut Value, meta: &ModelMetadata) {
    let has_modality = meta.modality.is_some()
        || !meta.input_modalities.is_empty()
        || !meta.output_modalities.is_empty();
    if has_modality {
        let modality_str = meta.modality.clone().unwrap_or_else(|| {
            format!(
                "{}->{}",
                meta.input_modalities.join("+"),
                meta.output_modalities.join("+")
            )
        });
        obj["architecture"] = json!({
            "modality": modality_str,
            "input_modalities": meta.input_modalities,
            "output_modalities": meta.output_modalities,
        });
    }
    let has_encode = meta.serves_embeddings() || meta.serves_rerank();
    if has_modality || meta.produces_media() || has_encode {
        let mut flare = serde_json::Map::new();
        if !meta.input_modalities.is_empty() {
            flare.insert("input_modalities".into(), json!(meta.input_modalities));
        }
        if !meta.output_modalities.is_empty() {
            flare.insert("output_modalities".into(), json!(meta.output_modalities));
        }
        if meta.produces_image() {
            flare.insert("resolutions".into(), json!(meta.resolutions));
            if let Some(ref def_res) = meta.default_resolution {
                flare.insert("default_resolution".into(), json!(def_res));
            }
            flare.insert("image_editing".into(), json!(meta.image_editing));
        }
        if meta.produces_video() {
            if !meta.video_variants.is_empty() {
                flare.insert("video_variants".into(), json!(meta.video_variants));
            }
            if let Some(ref def_size) = meta.default_video_size {
                flare.insert("default_video_size".into(), json!(def_size));
            }
            if let Some(ref def_secs) = meta.default_video_seconds {
                flare.insert("default_video_seconds".into(), json!(def_secs));
            }
            flare.insert("video_i2v".into(), json!(meta.video_i2v));
        }
        if meta.produces_audio_speech() {
            flare.insert("audio_speech".into(), json!(true));
        }
        if let Some(dim) = meta.embedding_dim {
            flare.insert("embedding_dim".into(), json!(dim));
        }
        if let Some(dim) = meta.score_dim {
            flare.insert("score_dim".into(), json!(dim));
        }
        if let Some(ref steps) = meta.steps {
            flare.insert(
                "steps".into(),
                json!({
                    "default": steps.default,
                    "min": steps.min,
                    "max": steps.max,
                }),
            );
        }
        obj["flare"] = Value::Object(flare);
    }
}

fn build_model_object(id: &str, list: &[&RouteTarget], hotswap_enabled: bool) -> Value {
    let mut obj = json!({
        "id": id,
        "object": "model",
        "owned_by": "chaldea",
    });
    if let Some(max_len) = list.iter().filter_map(|t| t.max_model_len).max() {
        obj["max_model_len"] = json!(max_len);
    }
    if let Some(meta) = select_canonical_meta(list) {
        attach_meta_fields(&mut obj, meta);
    }
    let mut chaldea = serde_json::Map::new();
    chaldea.insert("replicas".into(), json!(list.len()));
    chaldea.insert(
        "groups".into(),
        json!(list.iter().map(|t| t.group.as_str()).collect::<Vec<_>>()),
    );
    chaldea.insert("source".into(), json!(list[0].source));
    if hotswap_enabled {
        chaldea.insert("status".into(), json!(MODEL_STATUS_ACTIVE));
    }
    obj["chaldea"] = Value::Object(chaldea);
    obj
}

/// Select the canonical primary target for `[openai].active_model_alias` metadata advertisement.
/// Prefers text-producing models (so mixed LLM + image/video clusters keep advertising the alias
/// as a chat model for OpenAI gateways), breaking ties by lowest `(load, model, group)`.
fn select_primary_active_target(targets: &[RouteTarget]) -> Option<&RouteTarget> {
    targets.iter().min_by_key(|t| {
        let non_text = !t
            .model_meta
            .as_ref()
            .is_none_or(ModelMetadata::produces_text);
        let is_media = t
            .model_meta
            .as_ref()
            .is_some_and(ModelMetadata::produces_media);
        (
            non_text,
            is_media,
            t.load,
            t.model.as_str(),
            t.group.as_str(),
        )
    })
}

pub(super) fn build_active_alias_model_object(alias: &str, targets: &[RouteTarget]) -> Value {
    let mut obj = json!({
        "id": alias,
        "object": "model",
        "owned_by": "chaldea",
    });
    let primary = select_primary_active_target(targets);
    if let Some(p) = primary {
        let primary_replicas: Vec<&RouteTarget> =
            targets.iter().filter(|t| t.model == p.model).collect();
        if let Some(max_len) = primary_replicas
            .iter()
            .filter_map(|t| t.max_model_len)
            .max()
        {
            obj["max_model_len"] = json!(max_len);
        }
        if let Some(meta) = select_canonical_meta(&primary_replicas) {
            attach_meta_fields(&mut obj, meta);
        }
    }
    let groups: Vec<&str> = targets.iter().map(|t| t.group.as_str()).collect();
    obj["chaldea"] = json!({
        "replicas": targets.len(),
        "groups": groups,
        "source": "active_alias",
        "status": if targets.is_empty() { MODEL_STATUS_IDLE } else { MODEL_STATUS_ACTIVE },
        "hotswap": false,
        "active_target": primary.map(|t| t.model.as_str()),
    });
    obj
}

pub(super) fn build_active_alias_model_info(alias: &str, targets: &[RouteTarget]) -> Value {
    let primary = select_primary_active_target(targets);
    let primary_replicas: Vec<&RouteTarget> = match primary {
        Some(p) => targets.iter().filter(|t| t.model == p.model).collect(),
        None => Vec::new(),
    };
    let meta = select_canonical_meta(&primary_replicas);
    let max_len = primary_replicas
        .iter()
        .filter_map(|t| t.max_model_len)
        .max();
    let status = if targets.is_empty() {
        MODEL_STATUS_IDLE
    } else {
        MODEL_STATUS_ACTIVE
    };
    build_model_info_from_meta(alias, meta, max_len, Some(status))
}

fn build_dormant_model_object(entry: &DormantHotswapEntry) -> Value {
    let mut obj = json!({
        "id": entry.id,
        "object": "model",
        "owned_by": "chaldea",
    });
    if let Some(ref meta) = entry.model_meta {
        if let Some(max_len) = meta.max_model_len {
            obj["max_model_len"] = json!(max_len);
        }
        attach_meta_fields(&mut obj, meta);
    }
    obj["chaldea"] = json!({
        "replicas": 0,
        "groups": [entry.group],
        "source": "hotswap",
        "status": MODEL_STATUS_DORMANT,
        "hotswap": true,
    });
    obj
}

fn build_model_info_from_meta(
    id: &str,
    meta: Option<&ModelMetadata>,
    max_input_tokens: Option<u64>,
    status: Option<&'static str>,
) -> Value {
    let mode = meta.map_or("chat", ModelMetadata::litellm_mode);
    let supported_endpoints: Vec<&'static str> = match meta {
        Some(m) => m.supported_endpoints(),
        None => vec![
            "/v1/chat/completions",
            "/v1/responses",
            "/v1/messages",
            "/v1/completions",
        ],
    };
    let supports_vision = meta.is_some_and(ModelMetadata::accepts_image);
    let supports_video_input = meta.is_some_and(ModelMetadata::accepts_video);
    let mut info = serde_json::Map::new();
    info.insert("mode".into(), json!(mode));
    info.insert("supported_endpoints".into(), json!(supported_endpoints));
    info.insert("supports_vision".into(), json!(supports_vision));
    info.insert("supports_video_input".into(), json!(supports_video_input));
    if let Some(st) = status {
        info.insert("chaldea_status".into(), json!(st));
    }
    if meta.is_none_or(|m| m.produces_text() || m.serves_embeddings() || m.serves_rerank())
        && let Some(max_len) = max_input_tokens
    {
        info.insert("max_input_tokens".into(), json!(max_len));
    }
    if let Some(m) = meta {
        if let Some(dim) = m.embedding_dim {
            info.insert("embedding_dim".into(), json!(dim));
        }
        if let Some(dim) = m.score_dim {
            info.insert("score_dim".into(), json!(dim));
        }
    }
    if let Some(m) = meta
        && m.produces_image()
    {
        info.insert("supported_sizes".into(), json!(m.resolutions));
        if let Some(ref def_res) = m.default_resolution {
            info.insert("default_size".into(), json!(def_res));
        }
    }
    if let Some(m) = meta
        && m.produces_video()
    {
        let video_sizes = m.video_sizes();
        if !video_sizes.is_empty() {
            info.insert("supported_video_sizes".into(), json!(video_sizes));
        }
        if let Some(ref def_size) = m.default_video_size {
            info.insert("default_video_size".into(), json!(def_size));
        }
    }
    json!({
        "model_name": id,
        "model_info": Value::Object(info),
    })
}

pub(super) fn build_model_info_object(
    id: &str,
    list: &[&RouteTarget],
    hotswap_enabled: bool,
) -> Value {
    let meta = select_canonical_meta(list);
    let max_len = list.iter().filter_map(|t| t.max_model_len).max();
    build_model_info_from_meta(
        id,
        meta,
        max_len,
        hotswap_enabled.then_some(MODEL_STATUS_ACTIVE),
    )
}

/// Include active `model_map` aliases pointing to currently live groups so `/v1/models` stays
/// stable across swaps even when the alias differs from the upstream served model ID.
fn collect_active_alias_targets<'a>(
    policy: &HotswapPolicy,
    targets: &'a [RouteTarget],
    by_model: &BTreeMap<String, Vec<&'a RouteTarget>>,
) -> BTreeMap<String, Vec<&'a RouteTarget>> {
    let mut extra = BTreeMap::new();
    for (alias, group) in &policy.model_map {
        if by_model.contains_key(alias) {
            continue;
        }
        let matching: Vec<&'a RouteTarget> = targets.iter().filter(|t| t.group == *group).collect();
        if !matching.is_empty() {
            extra.insert(alias.clone(), matching);
        }
    }
    extra
}

pub(super) async fn list_model_info(State(app): State<Arc<App>>) -> Response {
    let targets = collect_targets(&app);
    let hotswap_enabled = app.config.openai.hotswap.enabled;
    let policy = resolve_policy_warm(&app).await;
    let mut by_model: BTreeMap<String, Vec<&RouteTarget>> = BTreeMap::new();
    for t in &targets {
        by_model.entry(t.model.clone()).or_default().push(t);
    }
    if let Some(ref policy) = policy {
        for (alias, list) in collect_active_alias_targets(policy, &targets, &by_model) {
            by_model.insert(alias, list);
        }
    }
    let live_ids: BTreeSet<String> = by_model.keys().cloned().collect();
    let mut data: Vec<Value> = by_model
        .into_iter()
        .map(|(id, list)| build_model_info_object(&id, &list, hotswap_enabled))
        .collect();
    let mut advertised_ids = live_ids;
    if let Some(alias) = app.config.openai.effective_active_model_alias()
        && !advertised_ids.contains(alias)
    {
        data.push(build_active_alias_model_info(alias, &targets));
        advertised_ids.insert(alias.to_owned());
    }
    if let Some(ref policy) = policy {
        for dormant in collect_dormant_hotswap_entries(&app, policy, &targets, &advertised_ids) {
            let max_len = dormant.model_meta.as_ref().and_then(|m| m.max_model_len);
            data.push(build_model_info_from_meta(
                &dormant.id,
                dormant.model_meta.as_ref(),
                max_len,
                Some(MODEL_STATUS_DORMANT),
            ));
        }
    }
    let body = json!({ "data": data }).to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

pub(super) async fn list_models(State(app): State<Arc<App>>) -> Response {
    let targets = collect_targets(&app);
    let hotswap_enabled = app.config.openai.hotswap.enabled;
    let policy = resolve_policy_warm(&app).await;
    let mut by_model: BTreeMap<String, Vec<&RouteTarget>> = BTreeMap::new();
    for t in &targets {
        by_model.entry(t.model.clone()).or_default().push(t);
    }
    if let Some(ref policy) = policy {
        for (alias, list) in collect_active_alias_targets(policy, &targets, &by_model) {
            by_model.insert(alias, list);
        }
    }
    let live_ids: BTreeSet<String> = by_model.keys().cloned().collect();
    let mut data: Vec<Value> = by_model
        .into_iter()
        .map(|(id, list)| build_model_object(&id, &list, hotswap_enabled))
        .collect();
    let mut advertised_ids = live_ids;
    if let Some(alias) = app.config.openai.effective_active_model_alias()
        && !advertised_ids.contains(alias)
    {
        data.push(build_active_alias_model_object(alias, &targets));
        advertised_ids.insert(alias.to_owned());
    }
    if let Some(ref policy) = policy {
        for dormant in collect_dormant_hotswap_entries(&app, policy, &targets, &advertised_ids) {
            data.push(build_dormant_model_object(&dormant));
        }
    }
    let body = json!({
        "object": "list",
        "data": data,
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

pub(super) async fn retrieve_model(
    State(app): State<Arc<App>>,
    path_res: Result<AxumPath<String>, PathRejection>,
) -> Response {
    let AxumPath(model_id) = match path_res {
        Ok(p) => p,
        Err(rej) => {
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_path",
                rej.body_text(),
            );
        }
    };
    let targets = collect_targets(&app);
    let hotswap_enabled = app.config.openai.hotswap.enabled;
    let policy = resolve_policy_warm(&app).await;
    let mapped_group = policy.as_ref().and_then(|p| p.alias_target(&model_id));
    let mut matched_by_alias = false;
    let mut matches: Vec<&RouteTarget> = targets.iter().filter(|t| t.model == model_id).collect();
    if matches.is_empty() {
        matches = targets.iter().filter(|t| t.group == model_id).collect();
    }
    if matches.is_empty()
        && let Some(g) = mapped_group
    {
        matches = targets.iter().filter(|t| t.group == g).collect();
        matched_by_alias = !matches.is_empty();
    }
    if !matches.is_empty() {
        let response_id = if matched_by_alias {
            model_id.trim()
        } else {
            matches[0].model.as_str()
        };
        let body = build_model_object(response_id, &matches, hotswap_enabled).to_string();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
    }
    if let Some(alias) = app.config.openai.effective_active_model_alias()
        && model_id.trim() == alias
    {
        let body = build_active_alias_model_object(alias, &targets).to_string();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
    }
    if let Some(ref policy) = policy {
        let live_ids: BTreeSet<String> = targets.iter().map(|t| t.model.clone()).collect();
        if let Some(dormant) = collect_dormant_hotswap_entries(&app, policy, &targets, &live_ids)
            .into_iter()
            .find(|d| d.id == model_id.trim() || d.group == model_id.trim())
        {
            let body = build_dormant_model_object(&dormant).to_string();
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                body,
            )
                .into_response();
        }
    }
    openai_error(
        StatusCode::NOT_FOUND,
        "invalid_request_error",
        "model_not_found",
        format!("Model '{model_id}' is not currently served"),
    )
}
